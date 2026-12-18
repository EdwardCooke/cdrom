package stephandlers

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"cdrom/internal/executor"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// fakeParkSupport is a stub executor.ParkSupport for the park-path tests: it
// records each Park call (the gate step + the step-results snapshot) and
// returns a configured disposition (won/lost the race, or an error).
type fakeParkSupport struct {
	mu       sync.Mutex
	calls    int
	gateStep string
	results  []executor.StepResult
	parked   bool
	err      error
	// onPark, when set, runs BEFORE the disposition is returned (lets a test
	// mutate the gate's state mid-detach — e.g. land a decision).
	onPark func()
}

func (f *fakeParkSupport) Park(ctx context.Context, gateStep string, stepResults []executor.StepResult) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.gateStep = gateStep
	f.results = stepResults
	if f.onPark != nil {
		f.onPark()
	}
	return f.parked, f.err
}

// parkApprovalStep builds an approval step carrying a park_after param.
func parkApprovalStep(parkAfter string) *dbpb.JobStep {
	params := map[string]*dbpb.ParamValue{
		ParamMessage:   stringParam("review the plan"),
		ParamParkAfter: stringParam(parkAfter),
	}
	return &dbpb.JobStep{Name: "approve", Type: TypeApproval, Params: params}
}

// TestApprovalStepParksAfterGrace verifies the F-13.1 detach path: an
// undecided gate whose grace window elapses CHECKPOINTS the execution (the
// gate step + the recorded step results) and returns executor.ErrParked —
// the worker's voluntary-detach signal — WITHOUT recording a step failure.
func TestApprovalStepParksAfterGrace(t *testing.T) {
	oldInterval := approvalPollInterval
	approvalPollInterval = 5 * time.Millisecond
	defer func() { approvalPollInterval = oldInterval }()

	gate := &fakeApproval{} // never resolves
	park := &fakeParkSupport{parked: true}
	collector := &executor.StepResultCollector{}
	ctx := executor.ContextWithApproval(context.Background(), gate)
	ctx = executor.ContextWithParkSupport(ctx, park)
	ctx = executor.ContextWithStepStatusReporter(ctx, collector)

	err := executor.Execute(ctx, &dbpb.JobSpec{Steps: []*dbpb.JobStep{parkApprovalStep("10ms")}}, testLogger())
	if !errors.Is(err, executor.ErrParked) {
		t.Fatalf("Execute error = %v, want it to wrap executor.ErrParked", err)
	}
	if park.calls != 1 {
		t.Fatalf("Park calls = %d, want 1", park.calls)
	}
	if park.gateStep != "approve" {
		t.Errorf("parked gate step = %q, want approve", park.gateStep)
	}
	// The gate step itself is NOT recorded as failed (the park record carries
	// the checkpoint; the executor propagated the sentinel unmodified).
	if results := collector.All(); len(results) != 0 {
		t.Errorf("collected results = %+v, want NONE (the gate step is neither succeeded nor failed)", results)
	}
}

// TestApprovalStepParkLostRace verifies that a park losing the race (a
// decision landed meanwhile) does NOT detach: the handler re-checks the gate
// and obeys the decision (here: approved → the step succeeds).
func TestApprovalStepParkLostRace(t *testing.T) {
	oldInterval := approvalPollInterval
	approvalPollInterval = 5 * time.Millisecond
	defer func() { approvalPollInterval = oldInterval }()

	gate := &fakeApproval{}
	park := &fakeParkSupport{
		parked: false, // the park lost
		// The decision landed WHILE the worker wound down: the re-check sees
		// it and the handler proceeds instead of detaching.
		onPark: func() { gate.result = executor.CheckApprovalResult{Resolved: true, Decision: "approved"} },
	}
	ctx := executor.ContextWithApproval(context.Background(), gate)
	ctx = executor.ContextWithParkSupport(ctx, park)

	if err := executor.Execute(ctx, &dbpb.JobSpec{Steps: []*dbpb.JobStep{parkApprovalStep("10ms")}}, testLogger()); err != nil {
		t.Fatalf("Execute: %v, want the approved continuation (the park lost the race)", err)
	}
	if park.calls != 1 {
		t.Errorf("Park calls = %d, want 1", park.calls)
	}
}

// TestApprovalStepNegativeParkDisablesParking verifies that a NEGATIVE
// park_after param disables parking (F-13.1 opt-out): the handler waits
// indefinitely even with a tiny window configured, and a decision resolves it.
func TestApprovalStepNegativeParkDisablesParking(t *testing.T) {
	oldInterval := approvalPollInterval
	approvalPollInterval = 5 * time.Millisecond
	defer func() { approvalPollInterval = oldInterval }()

	gate := &fakeApproval{}
	park := &fakeParkSupport{parked: true} // would detach IF asked
	ctx := executor.ContextWithApproval(context.Background(), gate)
	ctx = executor.ContextWithParkSupport(ctx, park)
	// Land the decision asynchronously so the (disabled-parking) handler
	// eventually resolves instead of hanging the test.
	go func() {
		time.Sleep(30 * time.Millisecond)
		gate.result = executor.CheckApprovalResult{Resolved: true, Decision: "approved"}
	}()

	done := make(chan error, 1)
	go func() {
		done <- executor.Execute(ctx, &dbpb.JobSpec{Steps: []*dbpb.JobStep{parkApprovalStep("-1s")}}, testLogger())
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not resolve; parking was apparently NOT disabled")
	}
	if park.calls != 0 {
		t.Errorf("Park calls = %d, want 0 (negative park_after disables parking)", park.calls)
	}
}

// TestApprovalStepParkSnapshotCarriesPriorResults verifies the checkpoint's
// EVIDENCE: the step-results snapshot handed to Park carries the PRIOR steps'
// outcomes and outputs (the reviewer's evidence + the resume worker's
// interpolation fuel).
func TestApprovalStepParkSnapshotCarriesPriorResults(t *testing.T) {
	oldInterval := approvalPollInterval
	approvalPollInterval = 5 * time.Millisecond
	defer func() { approvalPollInterval = oldInterval }()

	gate := &fakeApproval{}
	park := &fakeParkSupport{parked: true}
	collector := &executor.StepResultCollector{}
	ctx := executor.ContextWithApproval(context.Background(), gate)
	ctx = executor.ContextWithParkSupport(ctx, park)
	ctx = executor.ContextWithStepStatusReporter(ctx, collector)

	// A preceding step's outcome is simulated by RECORDING it directly (the
	// handler under test only cares about the snapshot it hands to Park).
	collector.ReportStepStatus("plan", executor.StepStatusSucceeded, "", map[string]string{"changes": "1 to destroy"})

	// Run ONLY the approval step, with the collector pre-seeded (the executor
	// records no status for the gate step on the park path).
	err := executor.Execute(ctx, &dbpb.JobSpec{Steps: []*dbpb.JobStep{parkApprovalStep("10ms")}}, testLogger())
	if !errors.Is(err, executor.ErrParked) {
		t.Fatalf("Execute error = %v, want executor.ErrParked", err)
	}
	if len(park.results) != 1 || park.results[0].Name != "plan" || park.results[0].Outputs["changes"] != "1 to destroy" {
		t.Errorf("park snapshot = %+v, want the seeded plan step with its outputs", park.results)
	}
}

// TestParkWindowDefaults verifies the context-carried grace window's
// fallback: no window set → the default (30 s); a set window → honoured.
func TestParkWindowDefaults(t *testing.T) {
	if d := parkWindowFromContext(context.Background()); d != defaultParkAfter {
		t.Errorf("default window = %v, want %v", d, defaultParkAfter)
	}
	ctx := ContextWithParkWindow(context.Background(), 7*time.Second)
	if d := parkWindowFromContext(ctx); d != 7*time.Second {
		t.Errorf("configured window = %v, want 7s", d)
	}
}
