package stephandlers

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"cdrom/internal/executor"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// TypeApproval is the step type of the built-in approval handler (F-13). A
// step of this type pauses the job at an approval gate: it reports the job as
// awaiting approval (with a message shown to the user) and then waits until an
// authorized user approves or rejects it. An approval approves the job (the
// step succeeds and the job continues to the next step); a rejection fails the
// job (the step fails and the job stops).
//
// The handler reads its settings from the step's Params map:
//   - "message" (string) — an optional message shown to the user while the job
//     is awaiting approval. It is a Go template rendered against the step's
//     condition context (its own env, the prior steps' status/outputs, the
//     upstream jobs' status/outputs, the job's identity, the run's parameters,
//     and the pipeline's named secrets as plaintext) — the same interpolation
//     a step's condition (F-06) and the run's spec fields (F-10) use. So a
//     message can reference a secret (`{{ .secrets.name }}`), a prior step's
//     output, a run parameter, or the job's identity. When empty, no message
//     is shown.
//
// The step's own Timeout bounds how long the job may wait at the gate: when it
// expires the job is reported timed_out (like any other step that exceeds its
// timeout). A job-level timeout (the spec's Timeout) also bounds the wait.
// Cancelling the job while it waits at the gate reports it cancelled.
//
// The handler obtains the approval gate from the execution target through the
// executor's Approval (set in the context by the agent or agent, which calls
// the API's ReportJobStatus to report awaiting_approval and CheckApproval to
// poll for the decision).
const TypeApproval = executor.TypeApproval

// Param keys the approval handler reads from a step's Params map.
const (
	ParamMessage   = "message"
	ParamApprovers = "approvers"
	ParamQuorum    = "quorum"
	// ParamParkAfter overrides the DEFAULT grace window (config
	// approval.park_after / CDROM_APPROVAL_PARK_AFTER) for THIS gate (F-13.1):
	// a Go duration string (e.g. "45s"). Positive values extend or shorten the
	// wait before the worker voluntarily detaches; zero/absent falls back to
	// the configured default. Negative values DISABLE parking for the gate
	// (the worker waits indefinitely — the F-13 behaviour).
	ParamParkAfter = "park_after"
)

// approvalPollInterval is how often the approval handler polls the API for the
// gate's decision while the job waits. It is a variable (not a constant) so
// tests can shorten it.
var approvalPollInterval = 1 * time.Second

// defaultParkAfter is the fallback grace window when NEITHER the step's
// park_after param NOR the target's configuration sets one (F-13.1): thirty
// seconds absorbs scripted/fast approvals without paying the respawn cost,
// while keeping residency bounded. The target's config (approval.park_after /
// CDROM_APPROVAL_PARK_AFTER) overrides this default; the handler receives the
// EFFECTIVE value through the context (see ContextWithParkWindow).
const defaultParkAfter = 30 * time.Second

type parkWindowKey struct{}

// ContextWithParkWindow returns a context that carries d, the EFFECTIVE grace
// window for approval gates on this target (F-13.1): the execution target
// resolves it from its configuration (approval.park_after /
// CDROM_APPROVAL_PARK_AFTER, falling back to defaultParkAfter) and sets it
// before running the job's spec. A non-positive d disables parking (the
// handler waits indefinitely — the F-13 behaviour).
func ContextWithParkWindow(ctx context.Context, d time.Duration) context.Context {
	return context.WithValue(ctx, parkWindowKey{}, d)
}

// parkWindowFromContext returns the effective grace window carried by ctx, or
// the default when none is set.
func parkWindowFromContext(ctx context.Context) time.Duration {
	if d, ok := ctx.Value(parkWindowKey{}).(time.Duration); ok {
		return d
	}
	return defaultParkAfter
}

func init() {
	executor.RegisterStepType(TypeApproval, runApprovalStep)
}

// runApprovalStep is the built-in "approval" step handler (F-13). It pauses
// the job at an approval gate: it renders the step's message against the step's
// condition context, reports the job as awaiting approval (so the UI can show
// the gate and its message), and then polls the gate until an authorized user
// approves or rejects it (or the step's context is done). An approval succeeds
// the step (the job continues); a rejection fails the job.
func runApprovalStep(ctx context.Context, step *dbpb.JobStep, logger *slog.Logger) error {
	gate := executor.ApprovalFromContext(ctx)
	if gate == nil {
		return fmt.Errorf("approval is not supported by this execution target")
	}

	// Render the approval message against the step's condition context (F-13):
	// the same data a step's condition (F-06) and the run's spec fields (F-10)
	// are rendered against (the step's env, the prior steps' status/outputs,
	// the upstream jobs' status/outputs, the job's identity, the run's
	// parameters, and the pipeline's named secrets as plaintext). The message
	// is a template, so it can reference a secret, a prior step's output, a run
	// parameter, or the job's identity. When the step sets no message, none is
	// shown.
	message := ""
	if raw := paramString(step, ParamMessage); raw != "" {
		rendered, err := executor.RenderTemplate(raw, executor.ConditionContextFromContext(ctx))
		if err != nil {
			return fmt.Errorf("approval message: %w", err)
		}
		message = rendered
	}

	// Assemble the gate's approver references and quorum depth (F-27): the
	// `approvers` param is a list of references (each `group:<name>`,
	// `role:<name>`, or a bare user identifier) and `quorum` is the number of
	// DISTINCT authorized approvers whose approvals resolve the gate (0/1
	// means a single approval resolves it). When `approvers` is absent or
	// empty the gate has no approver restriction (anyone with the relevant
	// F-14 permission may decide — the F-13 baseline).
	approvers := paramStrings(step, ParamApprovers)
	quorum := 0
	if raw := paramString(step, ParamQuorum); raw != "" {
		k, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || k < 1 {
			return fmt.Errorf("approval quorum: %q is not a positive integer", raw)
		}
		quorum = k
	}

	// Report the job as awaiting approval (F-13/F-27): the API persists the
	// status, message, and gate info (approvers + quorum + step name) so the
	// UI can show the gate and the decision-time authorization can resolve
	// the authorized set, and the execution target's status is now
	// awaiting_approval (a non-terminal, in-flight state).
	info := executor.GateInfo{
		Approvers: approvers,
		Quorum:    quorum,
		Step:      executor.StepNameFromContext(ctx),
	}
	if err := gate.ReportAwaitingApproval(ctx, message, info); err != nil {
		return fmt.Errorf("report awaiting approval: %w", err)
	}
	sink := executor.LogSinkFromContext(ctx)
	if sink != nil {
		now := time.Now().UTC()
		sink.WriteStepOutput(executor.StepNameFromContext(ctx), "stdout", []byte("awaiting approval\n"), now)
		if message != "" {
			sink.WriteStepOutput(executor.StepNameFromContext(ctx), "stdout", []byte("message: "+message+"\n"), now)
		}
	}

	// Resolve the gate's GRACE WINDOW (F-13.1): the step's `park_after` param
	// overrides the target's configured window; a NEGATIVE value disables
	// parking (the worker waits indefinitely — the F-13 behaviour).
	grace := parkWindowFromContext(ctx)
	if raw := paramString(step, ParamParkAfter); raw != "" {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil {
			return fmt.Errorf("approval park_after: %q is not a valid duration: %w", raw, err)
		}
		grace = d
	}

	// POLL THE GATE until it is resolved (approved or rejected), the job is
	// cancelled, the step's context is done (a timeout, a cancellation that
	// cancelled the context, or a target shutdown), or the GRACE WINDOW
	// elapses undecided (F-13.1: the worker then checkpoints the execution and
	// VOLUNTARILY DETACHES — the eviction that makes the wait cost nothing).
	deadline := time.Time{}
	if grace > 0 {
		deadline = time.Now().Add(grace)
	}
	for {
		result, err := gate.CheckApproval(ctx)
		if err != nil {
			// A transient failure to check the gate is not a decision: keep
			// polling (the gate's state is durable in the database). But if the
			// step's context is done, stop.
			if ctx.Err() != nil {
				return approvalContextDone(ctx)
			}
			continue
		}
		if result.Cancelled {
			// The job was cancelled while it waited at the gate: report it
			// cancelled (distinct from a failure or a timeout).
			return fmt.Errorf("%w: job cancelled while awaiting approval", executor.ErrCancelled)
		}
		if result.Resolved {
			if sink != nil {
				now := time.Now().UTC()
				if result.Decision == "approved" {
					sink.WriteStepOutput(executor.StepNameFromContext(ctx), "stdout", []byte("approval granted\n"), now)
				} else {
					sink.WriteStepOutput(executor.StepNameFromContext(ctx), "stdout", []byte("approval rejected\n"), now)
				}
				// Who decided, and why: the decider's identity and the
				// free-text reason they entered (either may be absent —
				// unauthenticated decisions carry no actor, and reasons are
				// optional). Logged only when present, so a bare decision
				// still reads as the plain granted/rejected line.
				if result.Actor != "" {
					sink.WriteStepOutput(executor.StepNameFromContext(ctx), "stdout", []byte("decided by: "+result.Actor+"\n"), now)
				}
				if result.Reason != "" {
					sink.WriteStepOutput(executor.StepNameFromContext(ctx), "stdout", []byte("reason: "+result.Reason+"\n"), now)
				}
			}
			if result.Decision == "approved" {
				return nil
			}
			return fmt.Errorf("approval rejected")
		}
		// Undecided: wait before polling again — but honour the grace
		// window's expiry (F-13.1). At expiry the worker CHECKPOINTS the
		// execution (the gate step + the recorded step results) and detaches;
		// a park that LOSES the race (a decision landed meanwhile) falls
		// through to obeying the decision instead.
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			if parked := detachAtGate(ctx, gate, sink); parked {
				return fmt.Errorf("%w: gate undecided after %s; execution parked", executor.ErrParked, grace)
			}
			// The park lost the race: re-check the gate and obey whatever
			// landed (approved / rejected / cancelled).
			continue
		}
		select {
		case <-ctx.Done():
			return approvalContextDone(ctx)
		case <-time.After(approvalPollInterval):
		}
	}
}

// detachAtGate checkpoints the execution at the gate (F-13.1) and reports the
// eviction: it snapshots the COLLECTOR's recorded step results (the prior
// steps' outcomes and outputs — the reviewer's evidence and the resume
// worker's interpolation fuel) and hands them, with the gate step's name, to
// the target's park support (the API's ParkJobExecution → the Database
// service's ParkExecution). It returns whether the park WON the race (the
// caller then detaches); false means a decision or a terminal report landed
// first and the caller must obey it instead.
func detachAtGate(ctx context.Context, gate executor.Approval, sink executor.LogSink) bool {
	stepName := executor.StepNameFromContext(ctx)
	var results []executor.StepResult
	if collector := executor.StepResultCollectorFromContext(ctx); collector != nil {
		results = collector.All()
	}
	parked, err := parkSupportFromContext(ctx).Park(ctx, stepName, results)
	if err != nil {
		// A failed checkpoint is fatal to the detach: the execution would be
		// left RUNNING with no worker (a zombie). Fail the job instead — the
		// operator can re-run; a silent stall cannot.
		if sink != nil {
			sink.WriteStepOutput(stepName, "stderr", []byte("park checkpoint failed: "+err.Error()+"; failing the job\n"), time.Now().UTC())
		}
		return false
	}
	if parked && sink != nil {
		sink.WriteStepOutput(stepName, "stdout", []byte("gate undecided after grace window; execution parked (worker detaching)\n"), time.Now().UTC())
	}
	return parked
}

// parkSupportFromContext returns the target's ParkSupport (F-13.1), or nil
// when the target does not support parking. Kept separate from the executor's
// accessor so the handler degrades gracefully (nil → the park loses → the
// handler keeps waiting, the F-13 behaviour).
func parkSupportFromContext(ctx context.Context) executor.ParkSupport {
	if ps := executor.ParkSupportFromContext(ctx); ps != nil {
		return ps
	}
	return noopParkSupport{}
}

// noopParkSupport is the degrade-safe ParkSupport for targets without park
// support: the park always "loses" (the handler keeps waiting, F-13).
type noopParkSupport struct{}

func (noopParkSupport) Park(context.Context, string, []executor.StepResult) (bool, error) {
	return false, nil
}

// approvalContextDone maps a done step context (while waiting at an approval
// gate) to the job's outcome: a deadline (the step's per-step timeout or the
// job-level timeout) is a timeout, and anything else (a cancellation that
// cancelled the context, or a target shutdown) is reported as-is (the target's
// FinishJob reports a cancellation as cancelled).
func approvalContextDone(ctx context.Context) error {
	if ctx.Err() == context.DeadlineExceeded {
		return fmt.Errorf("%w: approval timed out", executor.ErrTimeout)
	}
	return fmt.Errorf("approval interrupted: %w", ctx.Err())
}
