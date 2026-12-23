package api

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"

	apipb "cdrom/internal/gen/cdrom/api/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// captureStream is a minimal grpc.ServerStreamingServer backing for driving
// WatchJobs directly (without a gRPC transport): it swallows Sends, exposes
// Context() so the loop can be wound down by cancelling its context, and
// Close() trips that cancellation.
type captureStream struct {
	grpc.ServerStreamingServer[apipb.WatchMessage]
	ctx    context.Context
	cancel context.CancelFunc
	// sent records every message the handler pushed to the stream (the
	// handler CONSUMES the watcher channel's messages, so asserting on the
	// channel itself would race the handler's receive — the SENT log is the
	// observable end of the delivery chain).
	sent chan *apipb.WatchMessage
}

func newCaptureStream(parent context.Context) *captureStream {
	ctx, cancel := context.WithCancel(parent)
	return &captureStream{ctx: ctx, cancel: cancel, sent: make(chan *apipb.WatchMessage, 64)}
}

func (c *captureStream) Context() context.Context { return c.ctx }

func (c *captureStream) Send(m *apipb.WatchMessage) error {
	select {
	case c.sent <- m:
	default: // overflow: drop (the test asserts on the first arrivals anyway)
	}
	return nil
}

// Close winds the stream down: the WatchJobs loop observes the cancelled
// context and returns (discharging its cleanup defer).
func (c *captureStream) Close() { c.cancel() }

// openWatch launches WatchJobs in its own goroutine (the handler BLOCKS for
// the stream's lifetime) and returns a channel yielding the handler's return
// value — closure of the channel proves the handler RETURNED, hence that its
// cleanup defer ran.
func openWatch(s *GRPCServer, name, group string, stream *captureStream) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- s.WatchJobs(&apipb.WatchJobsRequest{AgentName: name, Group: group}, stream)
	}()
	return done
}

// waitForRegistry polls the server's registry until pred holds (or the
// deadline expires). Registry mutations happen asynchronously (the handler
// installs after it starts), so tests synchronize on the registry itself.
func waitForRegistry(t *testing.T, s *GRPCServer, pred func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !pred() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestWatchTakeoverKeepsLiveEntry covers the 2026-12-18 parked-gate incident:
// an agent recycling its WatchJobs stream (the 5-minute max-age recycle, or a
// credential rotation adopting a new stream) opens a SECOND stream for the
// same name. The superseding stream's install must SURVIVE the outgoing
// stream's departure: the old stream's cleanup prunes the live entry only
// while it still owns the name's registry generation. Before the fix, the
// old stream's unconditional `delete(s.live, name)` erased the NEW stream's
// live entry — the agent vanished from every push path (nudgeAgents /
// dispatch walk s.live) while its healthy stream stayed registered, and
// wake-ups (e.g. an approval of a PARKED job) went nowhere.
func TestWatchTakeoverKeepsLiveEntry(t *testing.T) {
	s := NewGRPCServer(nil, nil, nil, nil, nil, quietLog())

	// The FIRST stream opens and installs the live entry.
	first := newCaptureStream(context.Background())
	firstDone := openWatch(s, "recycler", "default", first)
	waitForRegistry(t, s, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.live["recycler"] != nil && s.watchers["recycler"] != nil
	}, "the first stream's registry entries")

	// The SECOND stream supersedes the first (same name): the first's channel
	// is CLOSED by the takeover, so the first handler wakes on its closed
	// channel and returns — its cleanup defer races the assertion below, so
	// the test WAITS for the handler to terminate (closure of firstDone is
	// the proof the defer ran).
	second := newCaptureStream(context.Background())
	secondDone := openWatch(s, "recycler", "default", second)
	waitForRegistry(t, s, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.streamGen["recycler"] == 2
	}, "the second stream's installation")

	select {
	case <-firstDone:
		// The superseded handler RETURNED: its cleanup defer has run.
	case <-time.After(3 * time.Second):
		t.Fatal("the superseded stream's handler never terminated")
	}

	// THE ASSERTION: the live entry must STILL BE THERE. Pre-fix, the first
	// stream's defer deleted it unconditionally, silencing every push path.
	s.mu.Lock()
	_, live := s.live["recycler"]
	_, watched := s.watchers["recycler"]
	s.mu.Unlock()
	if !live {
		t.Fatal("live entry was erased by the superseded stream's cleanup; push paths (nudge/dispatch) would skip the agent")
	}
	if !watched {
		t.Fatal("watcher entry disappeared after takeover")
	}

	// And a nudge must actually TRAVEL the whole chain: enqueue on the
	// survivor's watcher channel → the survivor handler's receive → its
	// Send to the stream. Asserting on the CHANNEL would race the handler's
	// consume, so the observable is the stream's SENT log.
	s.nudgeAgents(context.Background(), 24, "default", "")
	select {
	case msg := <-second.sent:
		if msg.GetNudge().GetJobId() != 24 {
			t.Errorf("delivered job = %d, want 24", msg.GetNudge().GetJobId())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("nudge never traveled the survivor's delivery chain")
	}

	// Wind the survivor down so its goroutine unwinds cleanly.
	second.Close()
	select {
	case <-secondDone:
	case <-time.After(3 * time.Second):
		t.Fatal("the surviving stream's handler never terminated")
	}
}

// TestWatchDepartureStillPrunes verifies the OTHER half of the invariant: a
// stream that departs WITHOUT a successor must prune the live entry (the
// agent is no longer push-addressable; its poll path remains).
func TestWatchDepartureStillPrunes(t *testing.T) {
	s := NewGRPCServer(nil, nil, nil, nil, nil, quietLog())

	stream := newCaptureStream(context.Background())
	done := openWatch(s, "departing", "default", stream)
	waitForRegistry(t, s, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.live["departing"] != nil
	}, "the live entry")

	stream.Close() // the stream's context dies: the handler unwinds
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the departing stream's handler never terminated")
	}

	// The handler RETURNED, so its cleanup defer ran: the registry must be
	// pruned (both entries gone).
	s.mu.Lock()
	_, live := s.live["departing"]
	_, watched := s.watchers["departing"]
	s.mu.Unlock()
	if live || watched {
		t.Fatalf("departure did not prune the registry (live=%v watched=%v)", live, watched)
	}
}

// TestListPendingJobsWakeupCatchup verifies the F-13.1 wake-up catch-up on
// the POLL path: with IncludeWakeupJobs set, the poll ALSO offers PARKED
// jobs whose approval gate has been APPROVED and that route to the caller
// (by group or environment). Undecided parked jobs and unrouted jobs are
// excluded; the flag off keeps the plain pending-only poll.
func TestListPendingJobsWakeupCatchup(t *testing.T) {
	parkedApprovedEnv := &dbpb.Job{Id: 24, Status: dbpb.JobStatus_JOB_STATUS_PARKED, ApprovalDecision: "approved", Environment: "production"}
	parkedUndecided := &dbpb.Job{Id: 25, Status: dbpb.JobStatus_JOB_STATUS_PARKED, Environment: "production"}
	parkedGroup := &dbpb.Job{Id: 26, Status: dbpb.JobStatus_JOB_STATUS_PARKED, ApprovalDecision: "approved", TargetGroup: "default"}
	unrelated := &dbpb.Job{Id: 27, Status: dbpb.JobStatus_JOB_STATUS_PARKED, ApprovalDecision: "approved", Environment: "staging"}

	db := &fakeAgentDB{parkedJobs: []*dbpb.Job{parkedApprovedEnv, parkedUndecided, parkedGroup, unrelated}}
	s := guardServer(t, db, nil)

	// Flag OFF: the plain pending-only poll (no wakeup listing).
	off, err := s.ListPendingJobs(context.Background(), &apipb.ListPendingJobsRequest{Group: "default"})
	if err != nil {
		t.Fatalf("ListPendingJobs: %v", err)
	}
	if len(off.GetJobs()) != 0 {
		t.Errorf("flag off: jobs = %d, want 0 (pending-only poll)", len(off.GetJobs()))
	}

	// Flag ON: the caller's group/default + the production environment pick
	// up the approved parked jobs; the undecided one and the staging one do
	// not.
	on, err := s.ListPendingJobs(context.Background(), &apipb.ListPendingJobsRequest{
		Group:             "default",
		Environments:      []string{"production"},
		IncludeWakeupJobs: true,
	})
	if err != nil {
		t.Fatalf("ListPendingJobs: %v", err)
	}
	got := map[int64]bool{}
	for _, j := range on.GetJobs() {
		got[j.GetId()] = true
	}
	for _, want := range []int64{24, 26} {
		if !got[want] {
			t.Errorf("wakeup poll missing approved parked job %d", want)
		}
	}
	for _, unwanted := range []int64{25, 27} {
		if got[unwanted] {
			t.Errorf("wakeup poll offered job %d (undecided or unrouted)", unwanted)
		}
	}
}

// TestListPendingJobsWakeupHalfWokenFanOut verifies the F-13.1 half-woken
// fan-out catch-up: a job whose ROW is RUNNING (the first agent woke it) but
// whose gate is approved and that STILL holds a parked execution (a sibling
// never woke) is offered by the wake-up poll — giving the stranded sibling
// its wake-up back. A running job with no parked execution (fully awake) and
// an undecided running job are NOT offered.
func TestListPendingJobsWakeupHalfWokenFanOut(t *testing.T) {
	// Half-woken: row RUNNING, approved, but dev-agent's execution is parked.
	halfWoken := &dbpb.Job{Id: 30, Status: dbpb.JobStatus_JOB_STATUS_RUNNING, ApprovalDecision: "approved", TargetGroup: "default"}
	// Fully awake: row RUNNING, approved, every execution terminal.
	fullyAwake := &dbpb.Job{Id: 31, Status: dbpb.JobStatus_JOB_STATUS_RUNNING, ApprovalDecision: "approved", TargetGroup: "default"}
	// Undecided running job: not a wake-up candidate.
	undecided := &dbpb.Job{Id: 32, Status: dbpb.JobStatus_JOB_STATUS_RUNNING, TargetGroup: "default"}

	db := &fakeAgentDB{
		runningJobs: []*dbpb.Job{halfWoken, fullyAwake, undecided},
		parkedExecutions: map[int64][]*dbpb.JobExecution{
			30: {{JobId: 30, AgentName: "dev-agent", Status: dbpb.JobStatus_JOB_STATUS_PARKED}},
			31: {{JobId: 31, AgentName: "dev-agent", Status: dbpb.JobStatus_JOB_STATUS_SUCCEEDED}},
			32: {},
		},
	}
	s := guardServer(t, db, nil)

	on, err := s.ListPendingJobs(context.Background(), &apipb.ListPendingJobsRequest{
		Group:             "default",
		IncludeWakeupJobs: true,
	})
	if err != nil {
		t.Fatalf("ListPendingJobs: %v", err)
	}
	got := map[int64]bool{}
	for _, j := range on.GetJobs() {
		got[j.GetId()] = true
	}
	if !got[30] {
		t.Error("wakeup poll missing the half-woken fan-out job 30 (approved + still-parked execution)")
	}
	if got[31] {
		t.Error("wakeup poll offered fully-awake running job 31 (no parked execution owed)")
	}
	if got[32] {
		t.Error("wakeup poll offered undecided running job 32")
	}
}
