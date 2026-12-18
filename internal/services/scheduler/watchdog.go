// Package scheduler — watchdog (F-03).
//
// The watchdog is the scheduler-side safety valve for job timeouts. The
// execution target (agent or agent) enforces a job's timeout by cancelling
// the running step and reporting timed_out; but if the target goes silent
// (a dead agent, a crashed agent, a lost stream) it never reports, and the
// job would sit "running" forever. The watchdog closes that gap: it
// periodically reaps running jobs that have exceeded their declared timeout,
// even when the target is unreachable.
//
// A job's effective timeout is its job-level timeout (spec.timeout) when set,
// otherwise the longest per-step timeout among its steps. A job with no
// timeout (job-level and per-step) runs unbounded and is never reaped. The
// deadline is measured from the job's started_at timestamp.
//
// Reaping is conditional (Database.ReapJob): it marks the job timed_out only
// if it is still pending or running, so a job that already reported a terminal
// status is left untouched. When a job is reaped the watchdog appends a
// "job_status" event to the shared event log (F-23), which every API pod tails
// and fans out to its UI clients, mirroring the job_status events a target's
// report would produce.
package scheduler

import (
	"context"
	"time"

	"google.golang.org/grpc"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// watchdogInterval is how often the watchdog scans for timed-out jobs. It is
// a variable (not a constant) so tests can shorten it.
var watchdogInterval = 5 * time.Second

// jobReaper is the subset of the Database client the watchdog uses to list
// running jobs and conditionally reap them. The concrete dbpb.DatabaseClient
// satisfies it; tests inject a fake.
type jobReaper interface {
	ListJobs(ctx context.Context, in *dbpb.ListJobsRequest, opts ...grpc.CallOption) (*dbpb.ListJobsResponse, error)
	ReapJob(ctx context.Context, in *dbpb.ReapJobRequest, opts ...grpc.CallOption) (*dbpb.ReapJobResponse, error)
	// ListJobExecutions lists a job's executions (one per agent that started
	// it); the orphan-execution sweep uses it to find executions whose target
	// died mid-flight.
	ListJobExecutions(ctx context.Context, in *dbpb.ListJobExecutionsRequest, opts ...grpc.CallOption) (*dbpb.ListJobExecutionsResponse, error)
	// FailOrphanExecution marks ONE execution failed (conditional on it
	// still being running — F-05 immunity server-side); the orphan-execution
	// sweep finalizes zombies through it.
	FailOrphanExecution(ctx context.Context, in *dbpb.FailOrphanExecutionRequest, opts ...grpc.CallOption) (*dbpb.FailOrphanExecutionResponse, error)
}

// jobStatusPublisher is the subset of the Database client the watchdog uses
// to append a "job_status" event for a reaped job to the shared event log
// (F-23). The concrete dbpb.DatabaseClient satisfies it; tests inject a fake.
type jobStatusPublisher interface {
	PublishJobStatus(ctx context.Context, in *dbpb.PublishJobStatusRequest, opts ...grpc.CallOption) (*dbpb.PublishEventResponse, error)
}

// StartWatchdog runs the job-timeout watchdog in the background until ctx is
// cancelled. It periodically reaps running jobs that have exceeded their
// declared timeout (F-03), covering the case where the execution target goes
// silent and never reports. It ALSO sweeps for ZOMBIE EXECUTIONS (below):
// executions left running by a target that died mid-flight on jobs with NO
// declared timeout — the timeout reaper cannot touch those, and an active
// zombie blocks every subsequent start of its coordinate. It is a no-op when
// the Database client is nil (e.g. in tests that do not exercise the
// watchdog).
func (s *Server) StartWatchdog(ctx context.Context) {
	if s.db == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(watchdogInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.observeLoopTick("watchdog", func() {
					s.reapTimedOutJobs(ctx, s.db, s.db)
					s.reapZombieExecutions(ctx, s.db)
				})
			}
		}
	}()
}

// observeLoopTick runs fn and records the tick's duration against the named
// loop's cdrom_scheduler_loop_duration_seconds histogram (F-20). It is a
// no-op for the recording when metrics are disabled.
func (s *Server) observeLoopTick(loop string, fn func()) {
	start := time.Now()
	fn()
	if s.metrics != nil {
		s.metrics.ObserveLoopDuration(loop, time.Since(start))
	}
}

// reapTimedOutJobs lists the in-flight jobs (running, or paused at an approval
// gate, F-13) and reaps any that have exceeded their effective timeout. A job
// with no timeout is never reaped. Reaping is conditional (Database.ReapJob),
// so a job that reported a terminal status between the list and the reap is
// left untouched. db and publisher are the watchdog's dependencies (the
// concrete clients in production, fakes in tests); publisher may be nil to
// skip the event append.
func (s *Server) reapTimedOutJobs(ctx context.Context, db jobReaper, publisher jobStatusPublisher) {
	// In-flight jobs are those that are running, paused at an approval gate
	// (F-13), or held by a manual environment (F-17). A target that goes
	// silent while waiting at a gate — or a job held at a manual environment
	// that is never proceeded — would otherwise sit in-flight forever, so the
	// watchdog reaps them too.
	var jobs []*dbpb.Job
	// NB: PARKED (F-13.1) is deliberately ABSENT: a parked job's timeout clock
	// is FROZEN (the elapsed-active time is banked on the execution's
	// checkpoint), so the watchdog must not reap it — the gate's age is
	// surfaced to reviewers instead.
	for _, status := range []dbpb.JobStatus{dbpb.JobStatus_JOB_STATUS_RUNNING, dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL, dbpb.JobStatus_JOB_STATUS_AWAITING_PROCEED} {
		response, err := db.ListJobs(ctx, &dbpb.ListJobsRequest{Status: status})
		if err != nil {
			s.logger.Warn("scheduler: watchdog list in-flight jobs", "status", status, "err", err)
			return
		}
		jobs = append(jobs, response.GetJobs()...)
	}
	now := time.Now()
	for _, job := range jobs {
		if job.GetTargetGroup() != "" {
			// A job that targets an agent group runs on every agent in the
			// group (fan-out). Each agent enforces its own execution's timeout
			// and reports it to its execution; the job's overall status is
			// derived from the executions by the job-status loop, which drops a
			// agent that has gone quiet (a dead agent's in-progress execution
			// does not block the job). The job-level watchdog would wrongly reap
			// the whole job as timed_out while other agents are still running,
			// so group jobs are not reaped here.
			continue
		}
		deadline, ok := jobDeadline(job)
		if !ok {
			// No timeout declared: the job runs unbounded.
			continue
		}
		if now.Before(deadline) {
			continue
		}
		if s.reap(ctx, db, publisher, job, deadline) {
			s.logger.Info("scheduler: reaped timed-out job", "job", job.GetId(), "deadline", deadline)
		}
	}
}

// reap marks a job timed_out (conditionally) and, if it was reaped, appends a
// "job_status" event to the shared event log (F-23) so every API pod can fan
// the status change out to its UI clients. It returns whether the job was
// reaped.
func (s *Server) reap(ctx context.Context, db jobReaper, publisher jobStatusPublisher, job *dbpb.Job, deadline time.Time) bool {
	jobID := job.GetId()
	resp, err := db.ReapJob(ctx, &dbpb.ReapJobRequest{Id: jobID})
	if err != nil {
		s.logger.Warn("scheduler: reap job", "job", jobID, "err", err)
		return false
	}
	if !resp.GetReaped() {
		// The job already reached a terminal state; nothing to do.
		return false
	}
	if s.metrics != nil {
		s.metrics.RecordWatchdogReap()
	}
	// Append the status change to the shared event log (F-23). A nil publisher
	// (e.g. in tests) simply skips the event — the persisted status is the
	// source of truth.
	if publisher != nil {
		if _, err := publisher.PublishJobStatus(ctx, &dbpb.PublishJobStatusRequest{
			JobId:       jobID,
			Status:      dbpb.JobStatus_JOB_STATUS_TIMED_OUT,
			Attempt:     job.GetAttempt(),
			MaxAttempts: job.GetMaxAttempts(),
		}); err != nil {
			s.logger.Warn("scheduler: publish reaped job status", "job", jobID, "err", err)
		}
	}
	return true
}

// zombieExecutionAge is how long an execution may sit ACTIVE (running) with
// its job no longer in flight before the zombie sweep deems its worker dead
// and fails it. Generous: a legitimately running job's execution is paired
// with an in-flight job row, and the job row leaves the in-flight set the
// moment the worker reports — so an execution outliving its job's in-flight
// window by this margin is definitively orphaned (a target that died
// mid-flight, or a worker that exited without reporting).
var zombieExecutionAge = 2 * time.Minute

// reapZombieExecutions sweeps for ZOMBIE executions (the companion to the
// timeout reaper): an execution left ACTIVE (running) while its JOB is no
// longer in flight (terminal, or pending after a re-run reset). Such an
// execution's worker is gone — the job's status moved on WITHOUT it — and
// left in place it occupies the (job, agent, attempt) ACTIVE coordinate, so
// StartJobExecution's duplicate-episode guard declines every subsequent
// start of that coordinate FOREVER (a re-run would pend eternally). The
// grace window (zombieExecutionAge past the job's last movement) protects
// executions that are merely BETWEEN the worker's start and its first
// report. Finalization goes through FailOrphanExecution (conditional on the
// execution still being running — F-05 immunity server-side).
func (s *Server) reapZombieExecutions(ctx context.Context, db jobReaper) {
	// Candidate jobs: every job NOT in an in-flight status. Their executions
	// are the only place a zombie can hide (an in-flight job's running
	// execution is legitimate — its worker may still be working).
	var candidates []*dbpb.Job
	for _, status := range []dbpb.JobStatus{
		dbpb.JobStatus_JOB_STATUS_SUCCEEDED,
		dbpb.JobStatus_JOB_STATUS_FAILED,
		dbpb.JobStatus_JOB_STATUS_CANCELLED,
		dbpb.JobStatus_JOB_STATUS_TIMED_OUT,
		dbpb.JobStatus_JOB_STATUS_SKIPPED,
		dbpb.JobStatus_JOB_STATUS_PENDING,
	} {
		response, err := db.ListJobs(ctx, &dbpb.ListJobsRequest{Status: status})
		if err != nil {
			s.logger.Warn("scheduler: zombie sweep list candidate jobs", "status", status.String(), "err", err)
			return
		}
		candidates = append(candidates, response.GetJobs()...)
	}
	threshold := time.Now().UTC().Add(-zombieExecutionAge)
	for _, job := range candidates {
		ref := jobUpdatedRef(job)
		if ref.After(threshold) {
			// The job moved recently (a re-run reset, a late report): give
			// its executions the grace window before judging them.
			continue
		}
		execs, err := db.ListJobExecutions(ctx, &dbpb.ListJobExecutionsRequest{JobId: job.GetId()})
		if err != nil {
			s.logger.Warn("scheduler: zombie sweep list executions", "job", job.GetId(), "err", err)
			continue
		}
		for _, ex := range execs.GetExecutions() {
			if ex.GetStatus() != dbpb.JobStatus_JOB_STATUS_RUNNING {
				continue
			}
			started := ex.GetStartedAt()
			if started == nil || started.AsTime().After(threshold) {
				continue // too young to judge
			}
			resp, err := db.FailOrphanExecution(ctx, &dbpb.FailOrphanExecutionRequest{
				JobId:     job.GetId(),
				AgentName: ex.GetAgentName(),
			})
			if err != nil {
				s.logger.Warn("scheduler: zombie sweep fail execution", "job", job.GetId(), "agent", ex.GetAgentName(), "err", err)
				continue
			}
			if resp.GetFailed() {
				s.logger.Info("scheduler: reaped zombie execution", "job", job.GetId(), "agent", ex.GetAgentName(), "attempt", ex.GetAttempt())
			}
		}
	}
}

// jobUpdatedRef returns the job's last-movement instant (updated_at when
// present, else created_at, else the epoch) — the zombie sweep's grace-window
// reference.
func jobUpdatedRef(job *dbpb.Job) time.Time {
	if ts := job.GetUpdatedAt(); ts != nil {
		return ts.AsTime()
	}
	if ts := job.GetCreatedAt(); ts != nil {
		return ts.AsTime()
	}
	return time.Time{}
}

// jobDeadline returns the deadline (started_at + effective timeout) for a job,
// and whether the job has a timeout at all. A job with no job-level timeout
// falls back to its longest per-step timeout; a job with neither has no
// deadline (ok is false) and runs unbounded. A job that has not started yet
// (no started_at) has no deadline either.
func jobDeadline(job *dbpb.Job) (time.Time, bool) {
	timeout := effectiveTimeout(job)
	if timeout <= 0 {
		return time.Time{}, false
	}
	started := job.GetStartedAt()
	if started == nil {
		// A job held by a manual environment (F-17) has no started_at (it is
		// held before dispatch); use created_at as the reference so the watchdog
		// can still reap it if it is held past its timeout. (Among the in-flight
		// statuses the watchdog lists, this is the only one that lacks a
		// started_at; running and awaiting-approval jobs always have one.)
		if created := job.GetCreatedAt(); created != nil {
			return created.AsTime().Add(timeout), true
		}
		return time.Time{}, false
	}
	return started.AsTime().Add(timeout), true
}

// effectiveTimeout returns a job's effective timeout: its job-level timeout
// (spec.timeout) when set, otherwise the longest per-step timeout among its
// steps. A job with no job-level timeout and no per-step timeouts has an
// effective timeout of zero (it runs unbounded).
func effectiveTimeout(job *dbpb.Job) time.Duration {
	if d := job.GetSpec().GetTimeout().AsDuration(); d > 0 {
		return d
	}
	var max time.Duration
	for _, step := range job.GetSpec().GetSteps() {
		if d := step.GetTimeout().AsDuration(); d > max {
			max = d
		}
	}
	return max
}
