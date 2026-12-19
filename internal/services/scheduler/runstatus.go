// Package scheduler — run-status loop (F-07).
//
// A pipeline run's overall status is derived from the statuses of its job
// instances. The execution targets report each job's status to the API, which
// persists it through the Database service; the run-status loop closes the
// loop by periodically re-deriving each in-flight run's status from its job
// instances and persisting the change (Database.UpdateRun) and appending a
// "run_status" event to the shared event log (F-23), which every API pod tails
// and fans out to its UI clients.
//
// Derivation: a run is succeeded only if every non-skipped job succeeded; it
// is failed if any job failed or timed out, cancelled if any job was
// cancelled, and running while any job is still pending or running. A run
// with no job instances (a pipeline with no job definitions) is succeeded.
package scheduler

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
	"cdrom/internal/models"
)

// runStatusInterval is how often the run-status loop re-derives in-flight
// runs' statuses. It is a variable (not a constant) so tests can shorten it.
var runStatusInterval = 5 * time.Second

// runStatusDB is the subset of the Database client the run-status loop uses
// to list in-flight runs, read a run's job instances, and persist a run's
// derived status. The concrete dbpb.DatabaseClient satisfies it; tests inject
// a fake.
type runStatusDB interface {
	ListRuns(ctx context.Context, in *dbpb.ListRunsRequest, opts ...grpc.CallOption) (*dbpb.ListRunsResponse, error)
	ListJobs(ctx context.Context, in *dbpb.ListJobsRequest, opts ...grpc.CallOption) (*dbpb.ListJobsResponse, error)
	GetRun(ctx context.Context, in *dbpb.GetRunRequest, opts ...grpc.CallOption) (*dbpb.PipelineRun, error)
	UpdateRun(ctx context.Context, in *dbpb.UpdateRunRequest, opts ...grpc.CallOption) (*dbpb.PipelineRun, error)
}

// runStatusPublisher is the subset of the Database client the run-status loop
// uses to append a "run_status" event to the shared event log (F-23) so every
// API pod can fan the run's status change out to its UI clients. The concrete
// dbpb.DatabaseClient satisfies it; tests inject a fake.
type runStatusPublisher interface {
	PublishRunStatus(ctx context.Context, in *dbpb.PublishRunStatusRequest, opts ...grpc.CallOption) (*dbpb.PublishEventResponse, error)
}

// StartRunStatusLoop runs the pipeline-run status loop in the background
// until ctx is cancelled. It periodically re-derives each in-flight run's
// status from its job instances (F-07). It is a no-op when the Database
// client is nil (e.g. in tests that do not exercise the loop).
func (s *Server) StartRunStatusLoop(ctx context.Context) {
	if s.db == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(runStatusInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.observeLoopTick("run_status", func() {
					s.processRunStatuses(ctx, s.db, s.db)
				})
			}
		}
	}()
}

// processRunStatuses re-derives the status of every CANDIDATE run from its
// job instances and, when the derived status differs from the stored one,
// persists it and appends a "run_status" event to the shared event log
// (F-23). Candidates are the in-flight runs (pending or running) PLUS any
// run holding an in-flight job instance: a run can WRONGLY sit terminal (a
// transient mis-derivation, a job re-run resetting it to pending, a
// re-delivery resurrecting work) while its jobs are still in flight, and a
// terminal run was formerly NEVER revisited — the wrong status stuck
// forever. The correction is symmetric with the derivation: once every job
// is terminal, the derived status agrees with reality and the loop goes
// quiet. db and publisher are the loop's dependencies (the concrete clients
// in production, fakes in tests); publisher may be nil to skip the event
// append.
func (s *Server) processRunStatuses(ctx context.Context, db runStatusDB, publisher runStatusPublisher) {
	runs, err := s.inFlightRuns(ctx, db)
	if err != nil {
		s.logger.Warn("scheduler: run-status list runs", "err", err)
		return
	}
	seen := make(map[int64]bool)
	for _, run := range runs {
		seen[run.GetId()] = true
		s.processRun(ctx, db, publisher, run)
	}
	// Supplement with runs holding in-flight jobs (possibly terminal runs).
	withLiveJobs, err := s.runsWithLiveJobs(ctx, db)
	if err != nil {
		s.logger.Warn("scheduler: run-status list runs with live jobs", "err", err)
		return
	}
	for _, run := range withLiveJobs {
		if seen[run.GetId()] {
			continue
		}
		s.processRun(ctx, db, publisher, run)
	}
}

// runsWithLiveJobs lists the DISTINCT runs that hold at least one in-flight
// job instance (pending, running, awaiting approval, or awaiting proceed).
// It powers the run-status loop's revisit of runs whose stored status is
// terminal but whose jobs are NOT (a re-run reset, a resurrection): without
// it, a wrongly-terminal run is never re-derived.
func (s *Server) runsWithLiveJobs(ctx context.Context, db runStatusDB) ([]*dbpb.PipelineRun, error) {
	byRun := make(map[int64]*dbpb.PipelineRun)
	order := make([]int64, 0, 8)
	for _, status := range []dbpb.JobStatus{
		dbpb.JobStatus_JOB_STATUS_PENDING,
		dbpb.JobStatus_JOB_STATUS_RUNNING,
		dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL,
		dbpb.JobStatus_JOB_STATUS_AWAITING_PROCEED,
		dbpb.JobStatus_JOB_STATUS_PARKED,
	} {
		response, err := db.ListJobs(ctx, &dbpb.ListJobsRequest{Status: status})
		if err != nil {
			return nil, err
		}
		for _, job := range response.GetJobs() {
			runID := job.GetRunId()
			if runID == 0 {
				continue
			}
			if _, ok := byRun[runID]; ok {
				continue
			}
			run, err := db.GetRun(ctx, &dbpb.GetRunRequest{Id: runID})
			if err != nil {
				// A job pointing at a missing run: skip it (the job's own
				// lifecycle is the scheduler's concern, not this loop's).
				s.logger.Warn("scheduler: run-status get run for live job", "run", runID, "err", err)
				continue
			}
			byRun[runID] = run
			order = append(order, runID)
		}
	}
	runs := make([]*dbpb.PipelineRun, 0, len(order))
	for _, runID := range order {
		runs = append(runs, byRun[runID])
	}
	return runs, nil
}

// inFlightRuns lists the runs that are not yet in a terminal state (pending,
// running, or waiting on a gate). The filter is applied in the database so
// the loop never pulls every historical run over the wire as the system grows.
func (s *Server) inFlightRuns(ctx context.Context, db runStatusDB) ([]*dbpb.PipelineRun, error) {
	var runs []*dbpb.PipelineRun
	for _, status := range []dbpb.RunStatus{dbpb.RunStatus_RUN_STATUS_PENDING, dbpb.RunStatus_RUN_STATUS_RUNNING, dbpb.RunStatus_RUN_STATUS_WAITING_GATE} {
		response, err := db.ListRuns(ctx, &dbpb.ListRunsRequest{Status: status})
		if err != nil {
			return nil, err
		}
		runs = append(runs, response.GetRuns()...)
	}
	return runs, nil
}

// processRun re-derives a single run's status from its job instances and, if
// it changed, persists the change (recording the run's start/finish times on
// the relevant transitions) and appends a "run_status" event to the shared
// event log (F-23).
func (s *Server) processRun(ctx context.Context, db runStatusDB, publisher runStatusPublisher, run *dbpb.PipelineRun) {
	jobsResp, err := db.ListJobs(ctx, &dbpb.ListJobsRequest{RunId: run.GetId()})
	if err != nil {
		s.logger.Warn("scheduler: run-status list jobs", "run", run.GetId(), "err", err)
		return
	}
	derived := deriveRunStatus(jobsResp.GetJobs())
	if derived == runStatusFromProto(run.GetStatus()) {
		// The run's status is already up to date; nothing to do.
		return
	}
	// The derived status differs from the stored one: persist it. Record the
	// start time when the run first leaves pending and the finish time when it
	// first reaches a terminal state.
	now := timestamppb.Now()
	update := &dbpb.UpdateRunRequest{Id: run.GetId(), Status: runStatusToProto(derived)}
	if derived != models.RunStatusPending && run.GetStartedAt() == nil {
		update.StartedAt = now
	}
	if isTerminalRunStatus(derived) && run.GetFinishedAt() == nil {
		update.FinishedAt = now
	}
	if _, err := db.UpdateRun(ctx, update); err != nil {
		s.logger.Warn("scheduler: run-status update run", "run", run.GetId(), "err", err)
		return
	}
	s.logger.Info("scheduler: run status changed", "run", run.GetId(), "status", derived)
	s.recordRunMetrics(run, derived, jobsResp.GetJobs(), now)
	if publisher == nil {
		return
	}
	if _, err := publisher.PublishRunStatus(ctx, &dbpb.PublishRunStatusRequest{
		RunId:  run.GetId(),
		Status: runStatusToProto(derived),
	}); err != nil {
		s.logger.Warn("scheduler: publish run status", "run", run.GetId(), "err", err)
	}
}

// recordRunMetrics records the run's status transition and, when the run
// reached a terminal state, its duration (start → finish) and lead time
// (creation → completion) for the DORA-style deployment indicators (F-20).
// The environment label is the highest environment the run's jobs targeted
// (empty when none). It is a no-op when metrics are disabled.
func (s *Server) recordRunMetrics(run *dbpb.PipelineRun, derived models.RunStatus, jobs []*dbpb.Job, now *timestamppb.Timestamp) {
	if s.metrics == nil {
		return
	}
	status := string(derived)
	trigger := run.GetTrigger()
	if trigger == "" {
		trigger = "manual"
	}
	environment := highestEnvironment(jobs)
	s.metrics.RecordRun(status, trigger, environment)
	if !isTerminalRunStatus(derived) {
		return
	}
	finished := now.AsTime()
	// EFFECTIVE START TIME: the fetched run's StartedAt is set when the run
	// LEFT PENDING — but a FAST run that jumps pending→terminal BETWEEN
	// scheduler ticks has StartedAt=nil on the fetched snapshot (it is
	// persisted in THIS tick's update, after the fetch). Fall back to now:
	// the run started at-or-after the last tick, so a ~0 duration is the
	// honest lower bound (better than silently dropping the observation).
	started := run.GetStartedAt()
	if started == nil {
		started = now
	}
	if d := finished.Sub(started.AsTime()); d >= 0 {
		s.metrics.ObserveRunDuration(status, trigger, environment, d)
	}
	if created := run.GetCreatedAt(); created != nil {
		if d := finished.Sub(created.AsTime()); d >= 0 {
			s.metrics.ObserveRunLeadTime(trigger, environment, d)
		}
	}
}

// environmentRank orders the built-in environments from least to most
// significant (F-17); an unknown environment ranks 0 (treated as the least
// significant).
func environmentRank(name string) int {
	switch name {
	case "dev":
		return 1
	case "staging":
		return 2
	case "prod":
		return 3
	case "prod-auto":
		return 4
	default:
		return 0
	}
}

// highestEnvironment returns the most significant environment any of the run's
// jobs targeted (F-17), or the empty string when none targets an environment.
func highestEnvironment(jobs []*dbpb.Job) string {
	best := ""
	bestRank := 0
	for _, job := range jobs {
		env := job.GetEnvironment()
		if env == "" {
			continue
		}
		if rank := environmentRank(env); rank > bestRank {
			bestRank = rank
			best = env
		}
	}
	return best
}

// deriveRunStatus derives a run's overall status from the statuses of its job
// instances (F-07):
//
//   - a run with no job instances is succeeded (a pipeline with no jobs);
//   - failed if any job failed or timed out;
//   - cancelled if any job was cancelled (and none failed/timed out);
//   - running while any job is pending or ACTIVELY running;
//   - waiting_gate when every in-flight job is PAUSED AT A GATE (F-13
//     approval, F-17 manual proceed, F-13.1 parked) — the run waits on a
//     DECISION, not on compute (a MIX of gated and genuinely running jobs
//     stays running: something is still progressing);
//   - succeeded otherwise (every job is succeeded or skipped, i.e. every
//     non-skipped job succeeded).
func deriveRunStatus(jobs []*dbpb.Job) models.RunStatus {
	if len(jobs) == 0 {
		return models.RunStatusSucceeded
	}
	anyCancelled := false
	anyActive := false
	anyGated := false
	for _, job := range jobs {
		switch job.GetStatus() {
		case dbpb.JobStatus_JOB_STATUS_FAILED, dbpb.JobStatus_JOB_STATUS_TIMED_OUT:
			return models.RunStatusFailed
		case dbpb.JobStatus_JOB_STATUS_CANCELLED:
			anyCancelled = true
		case dbpb.JobStatus_JOB_STATUS_PENDING, dbpb.JobStatus_JOB_STATUS_RUNNING:
			// Actively in flight (queued or computing): the run is running.
			anyActive = true
		case dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL, dbpb.JobStatus_JOB_STATUS_AWAITING_PROCEED, dbpb.JobStatus_JOB_STATUS_PARKED:
			// Paused at a gate (F-13 approval, F-17 manual proceed, F-13.1
			// parked — the worker evaporated, the job awaits a human): the
			// run is WAITING ON A DECISION while these are its only
			// in-flight jobs.
			anyGated = true
			// SUCCEEDED and SKIPPED are terminal and do not, on their own, fail
			// the run.
		}
	}
	if anyCancelled {
		return models.RunStatusCancelled
	}
	if anyActive {
		return models.RunStatusRunning
	}
	if anyGated {
		return models.RunStatusWaitingGate
	}
	return models.RunStatusSucceeded
}

// isTerminalRunStatus reports whether a run status is terminal (the run will
// not change again): succeeded, failed, or cancelled.
func isTerminalRunStatus(status models.RunStatus) bool {
	switch status {
	case models.RunStatusSucceeded, models.RunStatusFailed, models.RunStatusCancelled:
		return true
	default:
		return false
	}
}

// runStatusFromProto converts a proto RunStatus to the model's RunStatus.
func runStatusFromProto(status dbpb.RunStatus) models.RunStatus {
	switch status {
	case dbpb.RunStatus_RUN_STATUS_PENDING:
		return models.RunStatusPending
	case dbpb.RunStatus_RUN_STATUS_RUNNING:
		return models.RunStatusRunning
	case dbpb.RunStatus_RUN_STATUS_SUCCEEDED:
		return models.RunStatusSucceeded
	case dbpb.RunStatus_RUN_STATUS_FAILED:
		return models.RunStatusFailed
	case dbpb.RunStatus_RUN_STATUS_CANCELLED:
		return models.RunStatusCancelled
	case dbpb.RunStatus_RUN_STATUS_WAITING_GATE:
		return models.RunStatusWaitingGate
	default:
		return models.RunStatusPending
	}
}

// runStatusToProto converts the model's RunStatus to a proto RunStatus.
func runStatusToProto(status models.RunStatus) dbpb.RunStatus {
	switch status {
	case models.RunStatusPending:
		return dbpb.RunStatus_RUN_STATUS_PENDING
	case models.RunStatusRunning:
		return dbpb.RunStatus_RUN_STATUS_RUNNING
	case models.RunStatusSucceeded:
		return dbpb.RunStatus_RUN_STATUS_SUCCEEDED
	case models.RunStatusFailed:
		return dbpb.RunStatus_RUN_STATUS_FAILED
	case models.RunStatusCancelled:
		return dbpb.RunStatus_RUN_STATUS_CANCELLED
	case models.RunStatusWaitingGate:
		return dbpb.RunStatus_RUN_STATUS_WAITING_GATE
	default:
		return dbpb.RunStatus_RUN_STATUS_UNSPECIFIED
	}
}
