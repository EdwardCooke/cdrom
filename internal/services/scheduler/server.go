// Package scheduler implements the cdrom.scheduler.v1.Scheduler gRPC
// service: job lifecycle and dispatch.
//
// The API/controller layer calls SubmitJob to create a job. For high
// availability (F-23) the scheduler writes to the shared Database service
// only: it persists the job and appends an "assignment" event to the shared
// event log, which every API pod tails and fans out to its local agents. The
// scheduler no longer dials a specific API pod, so a job is delivered to
// whichever pod an agent happens to be connected to. Jobs with an empty
// target group are left pending for ephemeral Kubernetes agents.
//
// The scheduler holds no durable state of its own: all pipelines, jobs, and
// the event log are owned by the Database service. Agent registration,
// WatchJobs streams, and job status reporting live on the API service.
package scheduler

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
	schedpb "cdrom/internal/gen/cdrom/scheduler/v1"
	"cdrom/internal/metrics"
)

// Server implements the Scheduler gRPC service.
type Server struct {
	schedpb.UnimplementedSchedulerServer
	db      dbpb.DatabaseClient
	logger  *slog.Logger
	metrics *metrics.SchedulerMetrics
}

// NewServer creates a Scheduler service. db is the client for the Database
// service, which owns all durable state and the shared event log the scheduler
// publishes to (F-23).
func NewServer(db dbpb.DatabaseClient, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{db: db, logger: logger}
}

// SetMetrics attaches the scheduler's Prometheus metric set (F-20). When left
// nil (metrics disabled) all recording is a no-op.
func (s *Server) SetMetrics(m *metrics.SchedulerMetrics) {
	s.metrics = m
}

// ---------------------------------------------------------------------------
// Job control
// ---------------------------------------------------------------------------

// SubmitJob creates the job (persisted via the Database service) and, when a
// target group is set, appends an "assignment" event to the shared event log
// (F-23). Every API pod tails the log and nudges its local agents in the
// group, which fetch the job and claim it atomically. Jobs with an empty
// target group are left pending for an ephemeral worker.
//
// A job with dependencies (DependsOn, F-06) is never dispatched here: it is
// left pending and the background dependency resolver (dependencies.go)
// publishes it once every dependency has succeeded, or marks it skipped if
// any of them does not.
func (s *Server) SubmitJob(ctx context.Context, req *schedpb.SubmitJobRequest) (*schedpb.Job, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "job name is required")
	}
	created, err := s.db.CreateJob(ctx, &dbpb.CreateJobRequest{
		PipelineId:  req.GetPipelineId(),
		Name:        req.GetName(),
		TargetGroup: req.GetTargetGroup(),
		Spec:        req.GetSpec(),
		DependsOn:   req.GetDependsOn(),
		Key:         req.GetKey(),
		Needs:       req.GetNeeds(),
	})
	if err != nil {
		return nil, err
	}
	job := toProtoJob(created)

	// A job with dependencies (needs, F-08, or depends_on, F-06) is never
	// dispatched here: it is left pending and the background dependency
	// resolver (dependencies.go) releases it once every dependency has
	// succeeded (or marks it skipped if any of them does not). A job held by a
	// `manual` environment (F-17) is likewise not dispatched: it is held
	// (awaiting_proceed) until an explicit proceed call. The database service
	// resolves needs to depends_on, so a job created with needs comes back with
	// a non-empty depends_on.
	s.dispatchJob(ctx, created)
	return job, nil
}

// publishAssignment appends an "assignment" event to the shared event log
// (F-23) so every API pod can nudge its local agents in the group (or, for a
// job that targets an environment, F-17, its local agents that belong to the
// environment). It is best-effort: a failure to append does not fail the
// submit (the agent's periodic poll is the authoritative path).
func (s *Server) publishAssignment(ctx context.Context, jobID int64, group, environment string) {
	if s.db == nil {
		return
	}
	if _, err := s.db.PublishAssignment(ctx, &dbpb.PublishAssignmentRequest{JobId: jobID, TargetGroup: group, Environment: environment}); err != nil {
		s.logger.Warn("scheduler: publish assignment event", "job", jobID, "group", group, "environment", environment, "err", err)
	}
}

// GetJob fetches a job from the Database service.
func (s *Server) GetJob(ctx context.Context, req *schedpb.GetJobRequest) (*schedpb.Job, error) {
	job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetId()})
	if err != nil {
		return nil, err
	}
	return s.withApprovalVotes(ctx, job), nil
}

// ListJobs lists jobs from the Database service.
func (s *Server) ListJobs(ctx context.Context, req *schedpb.ListJobsRequest) (*schedpb.ListJobsResponse, error) {
	response, err := s.db.ListJobs(ctx, &dbpb.ListJobsRequest{
		PipelineId:  req.GetPipelineId(),
		Status:      req.GetStatus(),
		PipelineIds: req.GetPipelineIds(),
		Restricted:  req.GetRestricted(),
	})
	if err != nil {
		return nil, err
	}
	result := &schedpb.ListJobsResponse{}
	for _, job := range response.GetJobs() {
		result.Jobs = append(result.Jobs, s.withApprovalVotes(ctx, job))
	}
	return result, nil
}

// CancelJob cancels a job (F-05): it marks the job cancelled (persisted via
// the Database service) and appends a "cancel" event to the shared event log
// (F-23). Every API pod tails the log and delivers a JobCancellation down its
// local agents' WatchJobs streams (for a long-lived agent) so the agent
// running the job interrupts it; an ephemeral worker observes the cancellation
// on its next GetJob. Only pending or running jobs can be cancelled;
// cancelling an already-finished job is a no-op (idempotent).
//
// The cancellation is persisted with a conditional update (Database.CancelJob)
// so a job that already reported a terminal status is left untouched. The
// cancel event is best-effort: if no pod can deliver it (no live agent, or a
// pod is down) the job is still marked cancelled in the database, and the
// target's next status report (or the scheduler's watchdog) reconciles it.
func (s *Server) CancelJob(ctx context.Context, req *schedpb.CancelJobRequest) (*schedpb.Job, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	now := timestamppb.Now()
	resp, err := s.db.CancelJob(ctx, &dbpb.CancelJobRequest{Id: req.GetId(), FinishedAt: now})
	if err != nil {
		return nil, err
	}
	if !resp.GetCancelled() {
		// The job already reached a terminal state; cancelling it is a no-op.
		job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetId()})
		if err != nil {
			return nil, err
		}
		return toProtoJob(job), nil
	}
	// Append a cancel event to the shared event log (F-23) so every API pod
	// can deliver the cancellation to its local agents. Best-effort: a
	// failure to append does not undo the cancellation already persisted above.
	s.publishCancel(ctx, req.GetId())
	updated, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetId()})
	if err != nil {
		return nil, err
	}
	return toProtoJob(updated), nil
}

// publishCancel appends a "cancel" event to the shared event log (F-23) so
// every API pod can deliver the cancellation to its local agents.
func (s *Server) publishCancel(ctx context.Context, jobID int64) {
	if s.db == nil {
		return
	}
	if _, err := s.db.PublishCancel(ctx, &dbpb.PublishCancelRequest{JobId: jobID}); err != nil {
		s.logger.Warn("scheduler: publish cancel event", "job", jobID, "err", err)
	}
}

// publishJobStatus appends a "job_status" event for a job to the shared event
// log (F-23) so every API pod can fan the status change out to its UI clients.
// The status change itself is persisted by the caller (e.g. via
// Database.ResolveApproval); this only appends the event. Best-effort: a
// failure to append does not fail the caller.
func (s *Server) publishJobStatus(ctx context.Context, jobID int64) {
	if s.db == nil {
		return
	}
	job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: jobID})
	if err != nil {
		s.logger.Warn("scheduler: publish job status fetch job", "job", jobID, "err", err)
		return
	}
	if _, err := s.db.PublishJobStatus(ctx, &dbpb.PublishJobStatusRequest{
		JobId:       jobID,
		Status:      job.GetStatus(),
		Attempt:     job.GetAttempt(),
		MaxAttempts: job.GetMaxAttempts(),
	}); err != nil {
		s.logger.Warn("scheduler: publish job status event", "job", jobID, "err", err)
	}
}

// jobRerunner is the subset of the Database client the RerunJob RPC uses to
// reset a finished job to pending with a fresh attempt. The concrete
// dbpb.DatabaseClient satisfies it; tests inject a fake.
type jobRerunner interface {
	RerunJob(ctx context.Context, in *dbpb.RerunJobRequest, opts ...grpc.CallOption) (*dbpb.Job, error)
}

// jobPublisher is the subset of the Database client the RerunJob RPC uses to
// append an "assignment" event for the re-run job to the shared event log
// (F-23). The concrete dbpb.DatabaseClient satisfies it; tests inject a fake.
type jobPublisher interface {
	PublishAssignment(ctx context.Context, in *dbpb.PublishAssignmentRequest, opts ...grpc.CallOption) (*dbpb.PublishEventResponse, error)
}

// RerunJob re-runs a finished job (F-04): it resets the job to pending with a
// fresh attempt (attempt 1) and appends an "assignment" event to the shared
// event log (F-23), so the job runs again with the same spec. Only jobs in a
// terminal state (succeeded, failed, cancelled, or timed_out) can be re-run;
// a job that is still pending or running is rejected. db and publisher are
// the RPC's dependencies (the concrete clients in production, fakes in
// tests); publisher may be nil to skip the event append.
func (s *Server) rerunJob(ctx context.Context, db jobRerunner, publisher jobPublisher, jobID int64) (*schedpb.Job, error) {
	updated, err := db.RerunJob(ctx, &dbpb.RerunJobRequest{Id: jobID})
	if err != nil {
		return nil, err
	}
	job := toProtoJob(updated)
	s.logger.Info("scheduler: job re-run", "job", updated.GetId())
	if publisher == nil {
		return job, nil
	}
	// A re-run job is dispatched only when it is admitted (F-16): it fits
	// within every limit it is subject to. When a resource is at its limit the
	// job is left pending and the background admission loop dispatches it once
	// a slot frees.
	admitted, blockedBy := s.tryAdmit(ctx, updated)
	if !admitted {
		if s.metrics != nil {
			s.metrics.RecordDispatch(dispatchOutcome(blockedBy))
		}
		return job, nil
	}
	if s.metrics != nil {
		s.metrics.RecordDispatch("dispatched")
	}
	s.recordQueueWait(updated)
	if updated.GetTargetGroup() != "" {
		if _, err := publisher.PublishAssignment(ctx, &dbpb.PublishAssignmentRequest{JobId: updated.GetId(), TargetGroup: updated.GetTargetGroup(), Environment: updated.GetEnvironment()}); err != nil {
			s.logger.Warn("scheduler: publish re-run assignment failed; job left pending",
				"job", updated.GetId(), "group", updated.GetTargetGroup(), "err", err)
		}
	} else {
		s.logger.Info("scheduler: re-run job queued for ephemeral worker", "job", updated.GetId())
	}
	return job, nil
}

// RerunJob is the gRPC entrypoint for re-running a finished job (F-04).
func (s *Server) RerunJob(ctx context.Context, req *schedpb.RerunJobRequest) (*schedpb.Job, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	return s.rerunJob(ctx, s.db, s.db, req.GetId())
}

// ResolveApproval records the outcome of a job's approval gate (F-13/F-27):
// it persists the decision (approved or rejected), the actor, and the reason
// via the Database service (conditionally — only if the job is still awaiting
// approval), and appends a "job_status" event to the shared event log (F-23)
// so every API pod can fan the decision out to its UI clients. A job that is
// no longer awaiting approval (it was cancelled, or the gate was already
// resolved) is left untouched, so a late decision is a no-op. The execution
// target waiting at the gate observes the decision on its next CheckApproval
// poll and proceeds (approved) or fails the job (rejected).
//
// UNDER QUORUM (F-27): the caller (the API, which has ALREADY verified the
// actor is an authorized approver) invokes this only when the gate SHOULD
// resolve — i.e. a rejection (always resolves immediately) or an approval that
// brings the distinct-approved count to the quorum K. The scheduler CASTS the
// resolving vote into the quorum ledger (Database.CastApprovalVote, so the
// ledger is complete and attributable) and THEN flips the gate
// (Database.ResolveApproval). Without quorum (K <= 1) it behaves exactly as
// before: a single decision resolves the gate.
func (s *Server) ResolveApproval(ctx context.Context, req *schedpb.ResolveApprovalRequest) (*schedpb.Job, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	if req.GetDecision() != "approved" && req.GetDecision() != "rejected" {
		return nil, status.Error(codes.InvalidArgument, "decision must be \"approved\" or \"rejected\"")
	}
	// Load the job FIRST: the quorum-depth decision needs its gate fields
	// (approval_quorum, approval_step, attempt), and the vote ledger is keyed
	// on them.
	current, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetId()})
	if err != nil {
		return nil, err
	}
	// Under quorum, cast the resolving vote into the ledger (attributable to
	// this gate + attempt) before flipping. A rejection ALWAYS resolves
	// immediately; an approval resolves only when the API determined the
	// distinct-approved count reached K. Casting is conditional on the job
	// still being awaiting approval, so a racing resolution is harmless.
	if current.GetApprovalQuorum() > 1 {
		if _, err := s.db.CastApprovalVote(ctx, &dbpb.CastApprovalVoteRequest{
			JobId:    req.GetId(),
			Step:     current.GetApprovalStep(),
			Attempt:  current.GetAttempt(),
			Actor:    req.GetActor(),
			Decision: req.GetDecision(),
		}); err != nil {
			return nil, err
		}
	}
	resp, err := s.db.ResolveApproval(ctx, &dbpb.ResolveApprovalRequest{
		JobId:     req.GetId(),
		Decision:  req.GetDecision(),
		Actor:     req.GetActor(),
		Reason:    req.GetReason(),
		DecidedAt: timestamppb.Now(),
		Step:      current.GetApprovalStep(),
		Attempt:   current.GetAttempt(),
	})
	if err != nil {
		return nil, err
	}
	// Append a job_status event to the shared event log (F-23) so every API
	// pod can fan the decision out to its UI clients. Best-effort: a failure
	// to append does not undo the decision already persisted above.
	s.publishJobStatus(ctx, req.GetId())
	updated, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetId()})
	if err != nil {
		return nil, err
	}
	// WAKE-UP (F-13.1): an APPROVAL of a PARKED job (the worker evaporated at
	// the gate) leaves the job PARKED — the database's ResolveApproval
	// deliberately does not flip it (the orchestrator owns the wake). NUDGE
	// the agents serving the job: each claims its execution via
	// StartJobExecution (the resume flavor revives the parked execution and
	// mints a fresh job token) and spawns the resume worker. The nudge is
	// best-effort: a dropped push degrades to the agent's periodic poll (the
	// parked job's execution is still PARKED, and the poll's start attempt
	// revives it — the resume flavor is idempotent server-side).
	//
	// A LEADING-EDGE gate (F-13.1: the spec's HEAD step is an approval, so
	// the gate synthesized at dispatch with NO worker) flips the job back
	// to PENDING on approval. The ordinary dispatch machinery (the admission
	// loop, 5s) would eventually publish an assignment — but a FAST job can
	// complete before the second agent's poll sees it pending (the witnessed
	// fan-out starvation: dev-agent started and finished job 113 in <1s, beta's
	// next poll arrived after it was terminal). So publish the assignment
	// IMMEDIATELY here too: every agent in the group gets a push nudge at
	// the decision instant, and each claims its own execution via the
	// ordinary start lane. Best-effort, like the parked wake-up: a dropped
	// push degrades to the poll / admission loop.
	if resp.GetResolved() && req.GetDecision() == "approved" &&
		(updated.GetStatus() == dbpb.JobStatus_JOB_STATUS_PARKED ||
			updated.GetStatus() == dbpb.JobStatus_JOB_STATUS_PENDING) {
		s.publishAssignment(ctx, updated.GetId(), updated.GetTargetGroup(), updated.GetEnvironment())
		if updated.GetStatus() == dbpb.JobStatus_JOB_STATUS_PARKED {
			s.logger.Info("scheduler: parked job approved; nudged agents to resume", "job", req.GetId())
		} else {
			s.logger.Info("scheduler: leading-edge gate approved; nudged agents to dispatch", "job", req.GetId())
		}
	}
	if resp.GetResolved() {
		s.logger.Info("scheduler: approval gate resolved", "job", req.GetId(), "decision", req.GetDecision(), "actor", req.GetActor(), "quorum", current.GetApprovalQuorum())
	} else {
		s.logger.Info("scheduler: approval gate already resolved or not awaiting", "job", req.GetId())
	}
	return s.withApprovalVotes(ctx, updated), nil
}

// withApprovalVotes decorates a job's scheduler view with the CURRENT gate's
// quorum LEDGER (F-27) so the UI's approval prompt can show approvals
// collected vs. required. (The gate's approver references, quorum depth, and
// step are forwarded by toProtoJob itself.) The ledger is attached only when
// the job is awaiting approval with a quorum deeper than one (otherwise it is
// noise — and the extra Database call is avoided). Safe to call on every job
// in a list: the ledger lookup fires only for the (rare) awaiting-quorum jobs.
func (s *Server) withApprovalVotes(ctx context.Context, job *dbpb.Job) *schedpb.Job {
	out := toProtoJob(job)
	if job.GetStatus() == dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL && job.GetApprovalQuorum() > 1 {
		resp, err := s.db.ListApprovalVotes(ctx, &dbpb.ListApprovalVotesRequest{
			JobId:   job.GetId(),
			Step:    job.GetApprovalStep(),
			Attempt: job.GetAttempt(),
		})
		if err == nil {
			out.ApprovalVotes = resp.GetVotes()
		}
	}
	return out
}

// CreateRun starts a new execution of a pipeline (F-07): it asks the Database
// service to create the PipelineRun and one job instance per job definition in
// the pipeline (the database remaps each instance's depends_on from the
// definition ids to the new instance ids, atomically, in a single
// transaction), and then drives the instances:
//
//   - an instance with dependencies is left pending; the background dependency
//     resolver (dependencies.go) dispatches it once its dependencies succeed,
//     or marks it skipped if any of them does not;
//   - an instance with a target group is dispatched to the API, which fans it
//     out to the live agents in that group;
//   - an instance with an empty target group is left pending for an ephemeral
//     Kubernetes agent.
//
// The run's overall status is derived from its job instances by the
// scheduler's run-status loop (runstatus.go), not here.
func (s *Server) CreateRun(ctx context.Context, req *schedpb.CreateRunRequest) (*schedpb.Run, error) {
	if req.GetPipelineId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pipeline_id is required")
	}
	created, err := s.db.CreateRun(ctx, &dbpb.CreateRunRequest{
		PipelineId:         req.GetPipelineId(),
		Trigger:            req.GetTrigger(),
		Params:             req.GetParams(),
		PipelineVersion:    req.GetPipelineVersion(),
		ReleaseName:        req.GetReleaseName(),
		InheritReleaseName: req.GetInheritReleaseName(),
	})
	if err != nil {
		return nil, err
	}
	run := toProtoRun(created.GetRun())
	for _, job := range created.GetJobs() {
		s.dispatchRunInstance(ctx, job)
	}
	s.logger.Info("scheduler: run created", "run", run.GetId(), "pipeline", req.GetPipelineId(), "jobs", len(created.GetJobs()))
	return run, nil
}

// RestartRun spawns a RESUMPTION run (F-22): it asks the Database service to
// clone the anchor run's job rows (atomically, in one transaction — the
// ancestor closure of the cut point becomes terminal carry-over jobs
// replicating the anchor's real outcomes, the cut point and its descendants
// become fresh pending jobs bound to the anchor's verbatim snapshot) and then
// drives the FRESH suffix exactly like CreateRun: a suffix job with
// dependencies is left pending for the dependency resolver (which sees the
// terminal carry-over clones and releases it), and a suffix root flows to the
// admission gate. The carry-over prefix is terminal at birth and is never
// driven. The new run is rollback-origin (trigger "rollback",
// restores_run_id = the anchor): it is excluded from anchor selection and is
// exempt from a manual environment's proceed hold (see
// shouldHoldForProceed).
func (s *Server) RestartRun(ctx context.Context, req *schedpb.RestartRunRequest) (*schedpb.Run, error) {
	if req.GetAnchorRunId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "anchor_run_id is required")
	}
	if req.GetFromJobKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "from_job_key is required")
	}
	created, err := s.db.RestartRun(ctx, &dbpb.RestartRunRequest{
		AnchorRunId: req.GetAnchorRunId(),
		FromJobKey:  req.GetFromJobKey(),
	})
	if err != nil {
		return nil, err
	}
	run := toProtoRun(created.GetRun())
	for _, job := range created.GetJobs() {
		// Drive only the fresh suffix (pending clones): the carry-over prefix
		// is terminal at birth and must not be dispatched or re-admitted.
		if job.GetStatus() != dbpb.JobStatus_JOB_STATUS_PENDING {
			continue
		}
		s.dispatchRunInstance(ctx, job)
	}
	s.logger.Info("scheduler: resumption run created", "run", run.GetId(), "anchor", req.GetAnchorRunId(), "from_job", req.GetFromJobKey(), "jobs", len(created.GetJobs()))
	return run, nil
}

// TriggerRun starts a run of a pipeline from a trigger (F-09): it atomically
// claims the trigger's fire window (Database.TriggerRun, so a trigger can
// never fire twice for the same window) and, when this call created the run,
// drives its job instances exactly like CreateRun. The API's webhook endpoint
// and the scheduler's cron and event loops call it. When an earlier claim
// already started the run (a duplicate for the same window) this call is a
// no-op: it returns the existing run and drives nothing.
func (s *Server) TriggerRun(ctx context.Context, req *schedpb.TriggerRunRequest) (*schedpb.Run, error) {
	if req.GetPipelineId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pipeline_id is required")
	}
	if req.GetTriggerName() == "" {
		return nil, status.Error(codes.InvalidArgument, "trigger_name is required")
	}
	created, err := s.db.TriggerRun(ctx, &dbpb.TriggerRunRequest{
		PipelineId:     req.GetPipelineId(),
		TriggerName:    req.GetTriggerName(),
		TriggerType:    req.GetTriggerType(),
		Params:         req.GetParams(),
		DedupWindow:    req.GetDedupWindow(),
		UpstreamClaims: req.GetUpstreamClaims(),
	})
	if err != nil {
		return nil, err
	}
	run := toProtoRun(created.GetRun())
	if !created.GetCreated() {
		// An earlier claim already started this run for the trigger's fire
		// window; nothing to drive.
		s.logger.Info("scheduler: trigger run already claimed", "run", run.GetId(), "pipeline", req.GetPipelineId(), "trigger", req.GetTriggerName())
		return run, nil
	}
	for _, job := range created.GetJobs() {
		s.dispatchRunInstance(ctx, job)
	}
	s.logger.Info("scheduler: trigger run created", "run", run.GetId(), "pipeline", req.GetPipelineId(), "trigger", req.GetTriggerName(), "jobs", len(created.GetJobs()))
	if s.metrics != nil {
		s.metrics.RecordTriggerFired(triggerTypeKind(req.GetTriggerType()))
	}
	return run, nil
}

// triggerTypeKind maps a trigger's type to the short kind label used by the
// cdrom_scheduler_triggers_fired_total metric (F-20).
func triggerTypeKind(t dbpb.TriggerType) string {
	switch t {
	case dbpb.TriggerType_TRIGGER_TYPE_CRON:
		return "cron"
	case dbpb.TriggerType_TRIGGER_TYPE_WEBHOOK:
		return "webhook"
	case dbpb.TriggerType_TRIGGER_TYPE_EVENT:
		return "event"
	default:
		return "unknown"
	}
}

// dispatchRunInstance drives a single job instance of a run (F-07), mirroring
// SubmitJob's dispatch logic: an instance with dependencies (needs, F-08, or
// depends_on, F-06) is left pending for the dependency resolver; an instance
// with a target group has an "assignment" event appended to the shared event
// log (F-23), which every API pod tails and fans out to its local agents; an
// instance with an empty target group is left pending for an ephemeral worker.
func (s *Server) dispatchRunInstance(ctx context.Context, job *dbpb.Job) {
	s.dispatchJob(ctx, job)
}

// dispatchJob drives a single job through the dispatch decision (F-17, F-16):
// a job with dependencies (needs, F-08, or depends_on, F-06) is left pending
// for the dependency resolver; a job held by a `manual` environment (F-17) is
// held (awaiting_proceed) for an explicit proceed call; otherwise it is
// dispatched only when it is admitted (F-16) — it fits within every limit it
// is subject to (its concurrency keys, its target group's cap, and the global
// cap). When a resource is at its limit the job is left pending and the
// background admission loop dispatches it once a slot frees. A job with a
// target group has an "assignment" event appended to the shared event log
// (F-23); a job with an empty target group is left pending for an ephemeral
// agent.
// recordQueueWait observes a job's pending→running wait (F-20,
// cdrom_scheduler_queue_wait_seconds): the time from the job's creation (when
// it entered the pending queue) to now, when it is dispatched. It is recorded
// by the replica that dispatches the job, by target group (empty for a job
// with no group). It is a no-op when metrics are disabled or the job has no
// creation timestamp.
func (s *Server) recordQueueWait(job *dbpb.Job) {
	if s.metrics == nil {
		return
	}
	if created := job.GetCreatedAt(); created != nil {
		s.metrics.ObserveQueueWait(job.GetTargetGroup(), time.Since(created.AsTime()))
	}
}

func (s *Server) dispatchJob(ctx context.Context, job *dbpb.Job) {
	if len(job.GetDependsOn()) > 0 {
		s.logger.Info("scheduler: job held pending dependencies", "job", job.GetId(), "run", job.GetRunId(), "depends_on", job.GetDependsOn())
		return
	}
	// A pending job that targets a `manual` environment (F-17) is held
	// (awaiting_proceed) for an explicit proceed call: it is not dispatched
	// until someone proceeds it (ProceedRun / ProceedJob). A `manual`
	// environment overrides any trigger (cron / webhook / event) and the job's
	// own automation setting. The hold applies only to a pending job: a job
	// that has already been proceeded (running) is dispatched, not re-held.
	if job.GetStatus() == dbpb.JobStatus_JOB_STATUS_PENDING && s.shouldHoldForProceed(ctx, job) {
		s.holdForProceed(ctx, job.GetId())
		if s.metrics != nil {
			s.metrics.RecordDispatch("held_manual")
		}
		return
	}
	// A pending job whose SPEC LEADS with an approval gate (F-13.1) is
	// synthesized straight to awaiting_approval — NO worker is ever spawned
	// for it until the gate is decided (approval flips it back to pending and
	// the ordinary dispatch/pull machinery takes it from there). The
	// detection is atomic with the flip (Database.SynthesizeLeadingEdgeGate),
	// so a concurrent start or resolution wins gracefully.
	if job.GetStatus() == dbpb.JobStatus_JOB_STATUS_PENDING && s.synthesizeLeadingEdgeGate(ctx, job) {
		if s.metrics != nil {
			s.metrics.RecordDispatch("held_gate")
		}
		return
	}
	// A job is dispatched only when it is admitted (F-16): it fits within every
	// limit it is subject to. When a resource is at its limit the job is left
	// pending and the background admission loop dispatches it once a slot frees.
	admitted, blockedBy := s.tryAdmit(ctx, job)
	if !admitted {
		if s.metrics != nil {
			s.metrics.RecordDispatch(dispatchOutcome(blockedBy))
		}
		return
	}
	if s.metrics != nil {
		s.metrics.RecordDispatch("dispatched")
	}
	s.recordQueueWait(job)
	if job.GetTargetGroup() != "" || job.GetEnvironment() != "" {
		s.publishAssignment(ctx, job.GetId(), job.GetTargetGroup(), job.GetEnvironment())
	} else {
		s.logger.Info("scheduler: job queued for ephemeral worker", "job", job.GetId(), "run", job.GetRunId())
	}
}

// synthesizeLeadingEdgeGate asks the Database service to synthesize a
// leading-edge approval gate for a pending job (F-13.1): when the job's spec
// leads with an approval step or its environment requires approval, the job is
// flipped to awaiting_approval WITHOUT EVER SPAWNING A WORKER. True when the
// gate was synthesized (the job must NOT be dispatched); false otherwise (the
// job's leading edge is not a gate, or it was no longer pending — a concurrent
// start or resolution won). Best-effort: a failure to consult the database is
// not fatal — the job dispatches ordinarily (the gate, if any, is then caught
// at runtime by the approval handler, the pre-F-13.1 behavior).
func (s *Server) synthesizeLeadingEdgeGate(ctx context.Context, job *dbpb.Job) bool {
	if s.db == nil {
		return false
	}
	resp, err := s.db.SynthesizeLeadingEdgeGate(ctx, &dbpb.SynthesizeLeadingEdgeGateRequest{JobId: job.GetId()})
	if err != nil {
		s.logger.Warn("scheduler: synthesize leading-edge gate", "job", job.GetId(), "err", err)
		return false
	}
	if resp.GetSynthesized() {
		s.logger.Info("scheduler: job held at leading-edge approval gate (no worker spawned)", "job", job.GetId(), "run", job.GetRunId())
		// Append a job_status event to the shared event log (F-23) so every
		// API pod fans the gate out to its UI clients. Best-effort.
		s.publishJobStatus(ctx, job.GetId())
	}
	return resp.GetSynthesized()
}

// shouldHoldForProceed reports whether a job should be held (awaiting_proceed)
// for an explicit proceed call (F-17): its effective automation is manual. The
// environment's automation policy is authoritative when set (a job's own
// automation setting is consulted only when the environment has none
// configured); when neither the environment nor the job sets a policy the job
// is automatic (it proceeds on its own). A job that targets no environment is
// never held.
//
// Rollback-origin jobs are ALSO never held (F-22): the manual hold is an
// autonomy gate ("nothing deploys here unprompted"), and initiating a
// resumption IS the prompt — re-holding would strand an unattended automatic
// rollback (and would prevent the branch from reaching the approval gate,
// which is still honored at hand-off). The job's denormalized TriggerType
// ("rollback") marks the origin; ordinary runs are unaffected.
func (s *Server) shouldHoldForProceed(ctx context.Context, job *dbpb.Job) bool {
	if job.GetTriggerType() == "rollback" {
		return false
	}
	envName := job.GetEnvironment()
	if envName == "" {
		return false
	}
	env, err := s.db.GetEnvironment(ctx, &dbpb.GetEnvironmentRequest{Name: envName})
	if err != nil {
		// The environment is missing (it was deleted, or the Database client is
		// unavailable): the job is not held (it is dispatched on its own).
		return false
	}
	automation := env.GetAutomation()
	if automation == dbpb.Automation_AUTOMATION_UNSPECIFIED {
		// The environment sets no automation policy: the job's own setting
		// decides (both automatic and manual are valid in that case).
		automation = job.GetAutomation()
	}
	return automation == dbpb.Automation_AUTOMATION_MANUAL
}

// holdForProceed marks a job as awaiting_proceed (F-17): it is held for an
// explicit proceed call (ProceedRun / ProceedJob) before it is dispatched.
// Best-effort: a failure to persist the hold does not fail the dispatch
// (the job is left pending and the admission loop re-checks it).
func (s *Server) holdForProceed(ctx context.Context, jobID int64) {
	if _, err := s.db.UpdateJob(ctx, &dbpb.UpdateJobRequest{Id: jobID, Status: dbpb.JobStatus_JOB_STATUS_AWAITING_PROCEED}); err != nil {
		s.logger.Warn("scheduler: hold job for proceed", "job", jobID, "err", err)
		return
	}
	s.logger.Info("scheduler: job held for manual environment", "job", jobID)
}

// ProceedRun releases the jobs of a run that are held by a `manual` environment
// (F-17): for each of the run's jobs that is awaiting_proceed it releases the
// hold (Database.ProceedJob, conditionally) and dispatches it. A job that is no
// longer awaiting_proceed (it was cancelled, or it was already proceeded) is
// left untouched, so a late proceed is a no-op. It returns the run and the
// number of jobs it proceeded.
func (s *Server) ProceedRun(ctx context.Context, req *schedpb.ProceedRunRequest) (*schedpb.ProceedRunResponse, error) {
	if req.GetRunId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "run_id is required")
	}
	run, err := s.db.GetRun(ctx, &dbpb.GetRunRequest{Id: req.GetRunId()})
	if err != nil {
		return nil, err
	}
	response := &schedpb.ProceedRunResponse{Run: toProtoRun(run)}
	jobs, err := s.db.ListJobs(ctx, &dbpb.ListJobsRequest{RunId: req.GetRunId()})
	if err != nil {
		return nil, err
	}
	for _, job := range jobs.GetJobs() {
		if job.GetStatus() != dbpb.JobStatus_JOB_STATUS_AWAITING_PROCEED {
			continue
		}
		if _, err := s.ProceedJob(ctx, &schedpb.ProceedJobRequest{Id: job.GetId(), Actor: req.GetActor()}); err != nil {
			s.logger.Warn("scheduler: proceed job", "job", job.GetId(), "err", err)
			continue
		}
		response.Proceeded++
	}
	return response, nil
}

// ProceedJob releases a single job held by a `manual` environment (F-17): it
// releases the hold (Database.ProceedJob, conditionally — only if the job is
// still awaiting_proceed) and dispatches the job. A job that is no longer
// awaiting_proceed is left untouched, so a late proceed is a no-op.
func (s *Server) ProceedJob(ctx context.Context, req *schedpb.ProceedJobRequest) (*schedpb.Job, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	resp, err := s.db.ProceedJob(ctx, &dbpb.ProceedJobRequest{JobId: req.GetId(), Actor: req.GetActor()})
	if err != nil {
		return nil, err
	}
	if !resp.GetProceeded() {
		// The job is no longer awaiting_proceed (it was cancelled, or it was
		// already proceeded): a late proceed is a no-op. Return its current
		// state.
		job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetId()})
		if err != nil {
			return nil, err
		}
		return toProtoJob(job), nil
	}
	job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetId()})
	if err != nil {
		return nil, err
	}
	// The job was released from its hold: dispatch it (admit it and publish an
	// assignment, or queue it for an ephemeral worker).
	s.dispatchJob(ctx, job)
	return toProtoJob(job), nil
}

// ---------------------------------------------------------------------------
// Internals
// ---------------------------------------------------------------------------

func toProtoJob(job *dbpb.Job) *schedpb.Job {
	return &schedpb.Job{
		Id:               job.GetId(),
		PipelineId:       job.GetPipelineId(),
		RunId:            job.GetRunId(),
		Name:             job.GetName(),
		Status:           job.GetStatus(),
		TargetGroup:      job.GetTargetGroup(),
		StartedAt:        job.GetStartedAt(),
		FinishedAt:       job.GetFinishedAt(),
		Spec:             job.GetSpec(),
		Attempt:          job.GetAttempt(),
		MaxAttempts:      job.GetMaxAttempts(),
		DependsOn:        job.GetDependsOn(),
		StepResults:      job.GetStepResults(),
		Outputs:          job.GetOutputs(),
		UpstreamJobs:     job.GetUpstreamJobs(),
		IgnoreFailed:     job.GetIgnoreFailed(),
		Key:              job.GetKey(),
		RunParams:        job.GetRunParams(),
		ApprovalMessage:  job.GetApprovalMessage(),
		ApprovalDecision: job.GetApprovalDecision(),
		ApprovalActor:    job.GetApprovalActor(),
		ApprovalReason:   job.GetApprovalReason(),
		// The CURRENT gate's approver references, quorum depth, and step (F-27):
		// cheap to forward (no extra Database call), so every job view carries
		// them. The quorum LEDGER (approval_votes) is attached separately by
		// withApprovalVotes only for awaiting-quorum jobs.
		ApprovalApprovers: job.GetApprovalApprovers(),
		ApprovalQuorum:    job.GetApprovalQuorum(),
		ApprovalStep:      job.GetApprovalStep(),
		// The gate's ENTRY TIME (F-13.1): the UI computes the gate's AGE from
		// it (staleness visible without the timeout clock punishing it).
		ApprovalRequestedAt: job.GetApprovalRequestedAt(),
		Environment:         job.GetEnvironment(),
		Labels:              job.GetLabels(),
		// CarriedOver (F-22): marks a carry-over clone in a resumption run so
		// the UI (and the API's job views) can render the assumed prefix
		// distinctly from freshly-executed jobs.
		CarriedOver: job.GetCarriedOver(),
	}
}

// toProtoRun converts a db proto PipelineRun into the scheduler's Run message.
func toProtoRun(run *dbpb.PipelineRun) *schedpb.Run {
	return &schedpb.Run{
		Id:              run.GetId(),
		PipelineId:      run.GetPipelineId(),
		Status:          run.GetStatus(),
		Trigger:         run.GetTrigger(),
		Params:          run.GetParams(),
		StartedAt:       run.GetStartedAt(),
		FinishedAt:      run.GetFinishedAt(),
		CreatedAt:       run.GetCreatedAt(),
		UpdatedAt:       run.GetUpdatedAt(),
		TriggerName:     run.GetTriggerName(),
		SourceRunId:     run.GetSourceRunId(),
		PipelineVersion: run.GetPipelineVersion(),
		RestoresRunId:   run.GetRestoresRunId(),
		ReleaseName:     run.GetReleaseName(),
	}
}
