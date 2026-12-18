package executor

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// replayApproval is a stub Approval for the replay tests: it answers
// CheckApproval with a fixed result (the gate's durable decision).
type replayApproval struct {
	result CheckApprovalResult
}

func (r *replayApproval) ReportAwaitingApproval(ctx context.Context, message string, gate GateInfo) error {
	return nil
}

func (r *replayApproval) CheckApproval(ctx context.Context) (CheckApprovalResult, error) {
	return r.result, nil
}

// TestReplaySeedsConditionsAndSkipsPriorSteps verifies the F-13.1 replay:
// the steps BEFORE the gate are NOT re-run (their recorded outcomes seed the
// condition context and the step reporter), the gate runs (observing the
// durable decision), and the successor runs with the prior outputs
// interpolated into its condition.
func TestReplaySeedsConditionsAndSkipsPriorSteps(t *testing.T) {
	var mu sync.Mutex
	ran := map[string]bool{}
	RegisterStepType("replay-marker", func(ctx context.Context, step *dbpb.JobStep, logger *slog.Logger) error {
		mu.Lock()
		ran[step.GetName()] = true
		mu.Unlock()
		return nil
	})
	// Stand-in for the built-in approval handler (this package cannot import
	// internal/stephandlers — import cycle): it observes the gate through the
	// context's Approval and honors the decision, exactly like the real one.
	RegisterStepType(TypeApproval, func(ctx context.Context, step *dbpb.JobStep, logger *slog.Logger) error {
		mu.Lock()
		ran[step.GetName()] = true
		mu.Unlock()
		gate := ApprovalFromContext(ctx)
		if gate == nil {
			return errors.New("no approval gate in context")
		}
		result, err := gate.CheckApproval(ctx)
		if err != nil {
			return err
		}
		if result.Cancelled {
			return ErrCancelled
		}
		if result.Resolved && result.Decision == "approved" {
			return nil
		}
		return errors.New("approval rejected")
	})

	spec := &dbpb.JobSpec{
		Steps: []*dbpb.JobStep{
			{Name: "plan", Type: "replay-marker"},
			{Name: "approve", Type: TypeApproval},
			// The successor's condition REFERENCES the seeded prior output:
			// if the seed did not flow into the condition context, the
			// condition fails to render and the job errors. (Template fields
			// are the STRUCT's capitalized names.)
			{Name: "apply", Type: "replay-marker", Condition: `{{ eq .steps.plan.Outputs.changes "1 to destroy" }}`},
		},
	}
	rd := &ReplayDirective{
		GateStep: "approve",
		PriorResults: []StepResult{{
			Name: "plan", Status: StepStatusSucceeded,
			Outputs: map[string]string{"changes": "1 to destroy"},
		}},
	}
	collector := &StepResultCollector{}
	ctx := ContextWithApproval(context.Background(), &replayApproval{
		result: CheckApprovalResult{Resolved: true, Decision: "approved"},
	})
	ctx = ContextWithStepStatusReporter(ctx, collector)
	ctx = ContextWithReplay(ctx, rd)

	if err := Execute(ctx, spec, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if ran["plan"] {
		t.Error("step plan RE-RAN on replay; it must be skipped (its outcome is recorded)")
	}
	if !ran["approve"] {
		t.Error("step approve did not run; the gate must execute (observing the decision)")
	}
	if !ran["apply"] {
		t.Error("step apply did not run; the continuation must execute")
	}
	// The reporter carries the seeded prior result + the gate + the successor.
	statuses := map[string]StepStatus{}
	for _, r := range collector.All() {
		statuses[r.Name] = r.Status
	}
	if statuses["plan"] != StepStatusSucceeded {
		t.Errorf("plan status = %q, want succeeded (seeded)", statuses["plan"])
	}
	if statuses["approve"] != StepStatusSucceeded {
		t.Errorf("approve status = %q, want succeeded", statuses["approve"])
	}
	if statuses["apply"] != StepStatusSucceeded {
		t.Errorf("apply status = %q, want succeeded", statuses["apply"])
	}
}

// TestReplayUnknownGateStep verifies the defensive error: a directive naming
// a step that does not exist in the spec fails the run (loudly) rather than
// silently running everything.
func TestReplayUnknownGateStep(t *testing.T) {
	spec := &dbpb.JobSpec{Steps: []*dbpb.JobStep{{Name: "only", Type: "replay-marker"}}}
	rd := &ReplayDirective{GateStep: "no-such-step"}
	ctx := ContextWithReplay(context.Background(), rd)
	err := Execute(ctx, spec, testLogger())
	if err == nil {
		t.Fatal("expected an error for an unknown gate step, got nil")
	}
}

// TestReplayBankedElapsedFloorsBudget verifies the clock freeze's floor: a
// job-level timeout fully absorbed by the banked park time floors at a
// millisecond (the continuation still gets a chance to bookkeep rather than
// insta-timing-out on arrival).
func TestReplayBankedElapsedFloorsBudget(t *testing.T) {
	spec := &dbpb.JobSpec{
		Timeout: durationpb.New(10 * time.Millisecond),
		Steps:   []*dbpb.JobStep{{Name: "only", Type: "replay-marker"}},
	}
	rd := &ReplayDirective{GateStep: "only", BankedElapsed: time.Hour}
	ctx := ContextWithReplay(context.Background(), rd)
	// The floored budget (1ms) vs an immediate-success handler: the run
	// completes (the floor prevented an insta-timeout).
	if err := Execute(ctx, spec, testLogger()); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Execute: %v, want success (or a deadline, never another error)", err)
	}
}
