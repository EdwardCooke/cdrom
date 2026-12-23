package api

// F-31 §4 (HA) — the SHARED NAME LEASE: fleet-wide name-exclusivity
// arbitration over the F-23 lease primitives (Database service). These
// white-box tests drive the API's lease-mediated verbs against a SIMULATED
// lease keeper (faithful to AcquireLease's CAS semantics: free/stale/own ⇒
// acquire; another live holder ⇒ refuse) with a skimmable clock.

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	apipb "cdrom/internal/gen/cdrom/api/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// fakeLeaseSimulator emulates the Database service's lease table with the
// SAME CAS semantics as AcquireLease (conditional-update-then-insert):
// acquire succeeds when the lease is free, its TTL backstop has lapsed, its
// heartbeat is stale, or it is already held by the caller; it fails when
// another holder keeps a live lease.
type fakeLeaseSimulator struct {
	rows map[string]*fakeLeaseRow
	skew time.Duration // simulated elapsed time (tests age leases without sleeping)
}

type fakeLeaseRow struct {
	holder    string
	expiresAt time.Time
	lastHB    time.Time
}

func newFakeLeaseSimulator() *fakeLeaseSimulator {
	return &fakeLeaseSimulator{rows: map[string]*fakeLeaseRow{}}
}

func (s *fakeLeaseSimulator) now() time.Time { return time.Now().Add(s.skew) }

// acquire mirrors AcquireLease's decision (ttl/hbTTL from the request).
func (s *fakeLeaseSimulator) acquire(name, holder string, ttl, hbTTL time.Duration) bool {
	now := s.now()
	row, ok := s.rows[name]
	if ok {
		if row.holder == holder || !now.Before(row.expiresAt) || now.Sub(row.lastHB) > hbTTL {
			row.holder, row.expiresAt, row.lastHB = holder, now.Add(ttl), now
			return true
		}
		return false
	}
	s.rows[name] = &fakeLeaseRow{holder: holder, expiresAt: now.Add(ttl), lastHB: now}
	return true
}

func (s *fakeLeaseSimulator) holder(name string) (string, bool) {
	row, ok := s.rows[name]
	if !ok {
		return "", false
	}
	return row.holder, true
}

func (s *fakeLeaseSimulator) release(name, holder string) {
	if row, ok := s.rows[name]; ok && row.holder == holder {
		delete(s.rows, name)
	}
}

// leaseDB augments fakeAgentDB with the THREE lease RPCs the name guard
// consumes (everything else delegates to the embedded fake).
type leaseDB struct {
	*fakeAgentDB
	sim *fakeLeaseSimulator
}

func (f *leaseDB) AcquireLease(_ context.Context, in *dbpb.AcquireLeaseRequest, _ ...grpc.CallOption) (*dbpb.AcquireLeaseResponse, error) {
	acquired := f.sim.acquire(in.GetName(), in.GetHolder(), in.GetTtl().AsDuration(), in.GetHeartbeatTtl().AsDuration())
	return &dbpb.AcquireLeaseResponse{Acquired: acquired}, nil
}

func (f *leaseDB) GetLease(_ context.Context, in *dbpb.GetLeaseRequest, _ ...grpc.CallOption) (*dbpb.Lease, error) {
	row, ok := f.sim.rows[in.GetName()]
	if !ok {
		return nil, status.Error(codes.NotFound, "lease not found: "+in.GetName())
	}
	return &dbpb.Lease{
		Name:          in.GetName(),
		Holder:        row.holder,
		ExpiresAt:     timestamppb.New(row.expiresAt),
		LastHeartbeat: timestamppb.New(row.lastHB),
	}, nil
}

func (f *leaseDB) ReleaseLease(_ context.Context, in *dbpb.ReleaseLeaseRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.sim.release(in.GetName(), in.GetHolder())
	return &emptypb.Empty{}, nil
}

func leaseServer(t *testing.T, sim *fakeLeaseSimulator) *GRPCServer {
	t.Helper()
	base := &fakeAgentDB{agentRows: map[string]*dbpb.Agent{}}
	return NewGRPCServer(&leaseDB{fakeAgentDB: base, sim: sim}, nil, nil, nil, nil, quietLog())
}

// TestNameLease_FirstRegistrarWins: a free lease is acquired by the first
// incarnated registrar; a FOREIGN incarnation is refused while it is live.
func TestNameLease_FirstRegistrarWins(t *testing.T) {
	sim := newFakeLeaseSimulator()
	s := leaseServer(t, sim)

	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("first registrar: %v", err)
	}
	if h, ok := sim.holder(nameLeaseName("box")); !ok || h != "inc-A" {
		t.Fatalf("lease holder = %q/%v, want inc-A", h, ok)
	}
	// Foreign incarnation: refused, naming the holder.
	_, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-B"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("foreign registrar: code = %v (err %v), want FailedPrecondition", status.Code(err), err)
	}
	if msg := status.Convert(err).Message(); !containsFold(msg, "inc-A") {
		t.Errorf("refusal must name the holder; got %q", msg)
	}
	// Own incarnation: renewal (the registrar keeps its lease).
	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-A"}); err != nil {
		t.Errorf("own-incarnation renewal: %v", err)
	}
}

// TestNameLease_FastRestartInstant is the AUTO-RESTART CASE: the holder
// crashes and its supervisor restarts it QUICKLY (the lease is still FRESH —
// well inside the liveness window). The restart presents the SAME incarnation
// and re-acquires ITS OWN lease instantly (CAS holder-match) — no wait, no
// refusal. This is the property the persistent incarnation buys.
func TestNameLease_FastRestartInstant(t *testing.T) {
	sim := newFakeLeaseSimulator()
	s := leaseServer(t, sim)

	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("original registration: %v", err)
	}
	// The process dies (no deregistration — the lease stays held by inc-A,
	// FRESH). The restart re-registers with the same incarnation:
	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("FAST RESTART refused its own fresh lease: %v", err)
	}
	if h, _ := sim.holder(nameLeaseName("box")); h != "inc-A" {
		t.Errorf("holder after restart = %q, want inc-A", h)
	}
	// Meanwhile a RIVAL incarnation (a true twin) is STILL refused while the
	// lease is fresh:
	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-B"}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("twin during freshness: code = %v, want FailedPrecondition", status.Code(err))
	}
}

// TestNameLease_StaleYields: once the holder's renewals stop (death) and the
// liveness window lapses, a rival incarnation TAKES OVER the lease.
func TestNameLease_StaleYields(t *testing.T) {
	sim := newFakeLeaseSimulator()
	s := leaseServer(t, sim)

	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("original registration: %v", err)
	}
	// inc-A dies: age the lease past the liveness window (no renewals).
	sim.skew += nameLeaseLivenessWindow + time.Second
	// The rival takes over:
	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-B"}); err != nil {
		t.Fatalf("stale-lease takeover: %v", err)
	}
	if h, _ := sim.holder(nameLeaseName("box")); h != "inc-B" {
		t.Errorf("holder after takeover = %q, want inc-B", h)
	}
}

// TestNameLease_ReleaseOnDeregister: a CLEAN deregistration surrenders the
// lease, so the successor's registration acquires it INSTANTLY (no window
// wait) — and the surrender is holder-checked (a rival cannot steal it via
// someone else's deregistration).
func TestNameLease_ReleaseOnDeregister(t *testing.T) {
	sim := newFakeLeaseSimulator()
	s := leaseServer(t, sim)

	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("registration: %v", err)
	}
	if _, err := s.DeregisterAgent(context.Background(), &apipb.DeregisterAgentRequest{Name: "box", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("deregistration: %v", err)
	}
	if _, ok := sim.holder(nameLeaseName("box")); ok {
		t.Fatal("lease survived a clean deregistration")
	}
	// Successor acquires instantly (FREE lease — no skew needed):
	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-B"}); err != nil {
		t.Fatalf("successor registration: %v", err)
	}
	// Holder-checked release: inc-B's lease survives a STRANGER's release
	// attempt (forged deregistration with the wrong incarnation).
	sim.release(nameLeaseName("box"), "inc-forge")
	if h, ok := sim.holder(nameLeaseName("box")); !ok || h != "inc-B" {
		t.Errorf("forge-release stole the lease (holder %q/%v), want inc-B intact", h, ok)
	}
}

// TestHeartbeat_RenewsAndDetectsSeizure: a sound heartbeat RENEWS the lease
// (clearing the seizure clock); a heartbeat that finds a FOREIGN holder
// reports displacement (lease_displaced) and arms the seizure clock; a
// sustained revelation (past the grace) TEARS DOWN the watch stream.
func TestHeartbeat_RenewsAndDetectsSeizure(t *testing.T) {
	sim := newFakeLeaseSimulator()
	s := leaseServer(t, sim)

	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("registration: %v", err)
	}
	before := sim.rows[nameLeaseName("box")].lastHB

	// Sound beat: renewal (timestamp advances), no displacement.
	time.Sleep(10 * time.Millisecond)
	resp, err := s.Heartbeat(context.Background(), &apipb.HeartbeatRequest{Name: "box", Incarnation: "inc-A"})
	if err != nil {
		t.Fatalf("sound heartbeat: %v", err)
	}
	if resp.GetLeaseDisplaced() {
		t.Error("sound heartbeat reported displacement")
	}
	if !sim.rows[nameLeaseName("box")].lastHB.After(before) {
		t.Error("sound heartbeat did not renew the lease")
	}

	// A rival SEIZES the lease (simulate: inc-B took over after inc-A's
	// renewals lapsed). Beats now report displacement.
	sim.rows[nameLeaseName("box")] = &fakeLeaseRow{holder: "inc-B", expiresAt: sim.now().Add(time.Hour), lastHB: sim.now()}
	resp, err = s.Heartbeat(context.Background(), &apipb.HeartbeatRequest{Name: "box", Incarnation: "inc-A"})
	if err != nil {
		t.Fatalf("seized heartbeat: %v", err)
	}
	if !resp.GetLeaseDisplaced() {
		t.Error("seized heartbeat did not report displacement")
	}
	// Arm the grace exhaustion directly (the second revelation one heartbeat
	// later would do it organically): rewind seizedSince past the grace.
	s.mu.Lock()
	if la, ok := s.live["box"]; ok {
		la.seizedSince = time.Now().Add(-nameStealStalenessMargin)
	}
	s.mu.Unlock()
	ch := make(chan *apipb.WatchMessage, 1)
	s.mu.Lock()
	s.watchers["box"] = ch
	s.mu.Unlock()
	resp, err = s.Heartbeat(context.Background(), &apipb.HeartbeatRequest{Name: "box", Incarnation: "inc-A"})
	if err != nil {
		t.Fatalf("third heartbeat: %v", err)
	}
	if !resp.GetLeaseDisplaced() {
		t.Error("expected displacement again")
	}
	s.mu.Lock()
	_, stillWatching := s.watchers["box"]
	_, stillLive := s.live["box"]
	s.mu.Unlock()
	if stillWatching || stillLive {
		t.Errorf("sustained seizure did not tear the stream down (watchers=%v live=%v)", stillWatching, stillLive)
	}
}

// TestWorkVerbs_AdmittedOnlyForLeaseHolder: poll and start are admitted ONLY
// for the incarnation that holds the name's lease — a displaced agent cannot
// draw work for a contested name.
func TestWorkVerbs_AdmittedOnlyForLeaseHolder(t *testing.T) {
	sim := newFakeLeaseSimulator()
	s := leaseServer(t, sim)

	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Group: "g", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("registration: %v", err)
	}
	// inc-A (holder): admitted.
	if _, err := s.ListPendingJobs(context.Background(), &apipb.ListPendingJobsRequest{Group: "g", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("holder poll: %v", err)
	}
	// inc-B (rival, lease held by inc-A): refused.
	if _, err := s.ListPendingJobs(context.Background(), &apipb.ListPendingJobsRequest{Group: "g", Incarnation: "inc-B"}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("rival poll: code = %v (err %v), want PermissionDenied", status.Code(err), err)
	}
	if _, err := s.StartJobExecution(context.Background(), &apipb.StartJobExecutionRequest{JobId: 1, AgentName: "box", Incarnation: "inc-B"}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("rival start: code = %v (err %v), want PermissionDenied", status.Code(err), err)
	}
	// Legacy posture (no incarnation): admitted (backward-compatible verbs).
	if _, err := s.ListPendingJobs(context.Background(), &apipb.ListPendingJobsRequest{Group: "g"}); err != nil {
		t.Errorf("legacy poll: %v", err)
	}
}

// TestWatch_OpenRequiresLease: opening a watch stream requires the opener to
// hold the name's lease (a stream is contact — the API will not hold a push
// lane for a displaced agent).
func TestWatch_OpenRequiresLease(t *testing.T) {
	sim := newFakeLeaseSimulator()
	s := leaseServer(t, sim)

	if _, err := s.RegisterAgent(context.Background(), &apipb.RegisterAgentRequest{Name: "box", Incarnation: "inc-A"}); err != nil {
		t.Fatalf("registration: %v", err)
	}
	// A rival attempting to open the stream is refused (the fake stream's
	// context is inert; the refusal precedes any send).
	fs := &stubWatchStream{req: &apipb.WatchJobsRequest{AgentName: "box", Group: "g", Incarnation: "inc-B"}}
	if err := s.WatchJobs(fs.req, fs); status.Code(err) != codes.PermissionDenied {
		t.Errorf("rival watch-open: code = %v (err %v), want PermissionDenied", status.Code(err), err)
	}
	// The holder opens freely (the stream then parks in its receive loop —
	// the stub's context cancels it promptly).
	fsHold := &stubWatchStream{req: &apipb.WatchJobsRequest{AgentName: "box", Group: "g", Incarnation: "inc-A"}}
	fsHold.ctx, fsHold.cancel = context.WithCancel(context.Background())
	fsHold.cancel() // park the loop: the context is already done
	if err := s.WatchJobs(fsHold.req, fsHold); err != nil {
		t.Errorf("holder watch-open: %v", err)
	}
}

// stubWatchStream is a minimal server-stream stub for WatchJobs-open tests:
// it embeds the (unused) interface and overrides only Context/Send — the
// open path either refuses before looping or parks on the done context.
type stubWatchStream struct {
	grpc.ServerStreamingServer[apipb.WatchMessage]
	req    *apipb.WatchJobsRequest
	ctx    context.Context
	cancel context.CancelFunc
}

func (s *stubWatchStream) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}
func (s *stubWatchStream) Send(*apipb.WatchMessage) error { return nil }

// leaseGuardServer builds a server over the lease simulator WITH a real
// agent-credential verifier installed (the guard tests' IdP harness), so the
// poll's identity binding resolves the caller's AGENT NAME — the path the
// group-lease bug hid behind.
func leaseGuardServer(t *testing.T, sim *fakeLeaseSimulator, base string, db *fakeAgentDB) *GRPCServer {
	t.Helper()
	s := NewGRPCServer(&leaseDB{fakeAgentDB: db, sim: sim}, nil, nil, nil, nil, quietLog())
	s.SetAgentCredentialVerifier(newGuardVerifier(t, base, db))
	return s
}

// TestPollLeaseKeyedOnAgentNameNotGroup is the F-31 §4 fan-out regression:
// two agents SHARE a group ("default"). Each holds its OWN name lease. The
// poll's lease check must key on the AGENT NAME — a group-keyed check lets
// whichever incarnation grabbed the group lease first block every sibling
// from polling forever (the witnessed starvation: beta-agent's poll was
// refused 1773 times while dev-agent held the "default" lease, so beta
// never drew work and fan-out jobs ran on one agent only).
func TestPollLeaseKeyedOnAgentNameNotGroup(t *testing.T) {
	base, idpClient, _ := startTestIDPCredentials(t)
	credDev, jwtDev := issueCred(t, idpClient, "dev-agent")
	credBeta, jwtBeta := issueCred(t, idpClient, "beta-agent")
	db := &fakeAgentDB{
		credRows: map[string]*dbpb.AgentCredential{
			credDev.GetId():  credDev,
			credBeta.GetId(): credBeta,
		},
		agentRows: map[string]*dbpb.Agent{
			"dev-agent":  {Name: "dev-agent", Group: "default"},
			"beta-agent":  {Name: "beta-agent", Group: "default"},
		},
	}
	sim := newFakeLeaseSimulator()
	s := leaseGuardServer(t, sim, base, db)

	// Both agents register (each acquires its OWN name lease).
	if _, err := s.RegisterAgent(bearerCtx(jwtDev), &apipb.RegisterAgentRequest{Name: "dev-agent", Group: "default", Incarnation: "inc-dev"}); err != nil {
		t.Fatalf("dev register: %v", err)
	}
	if _, err := s.RegisterAgent(bearerCtx(jwtBeta), &apipb.RegisterAgentRequest{Name: "beta-agent", Group: "default", Incarnation: "inc-beta"}); err != nil {
		t.Fatalf("beta register: %v", err)
	}
	// BOTH poll the shared group queue: each holds its own name lease, so
	// neither is blocked by the other's presence in the group.
	if _, err := s.ListPendingJobs(bearerCtx(jwtDev), &apipb.ListPendingJobsRequest{Group: "default", Incarnation: "inc-dev"}); err != nil {
		t.Errorf("dev poll: %v, want admitted (holds its own name lease)", err)
	}
	if _, err := s.ListPendingJobs(bearerCtx(jwtBeta), &apipb.ListPendingJobsRequest{Group: "default", Incarnation: "inc-beta"}); err != nil {
		t.Errorf("beta poll: %v, want admitted (holds its own name lease)", err)
	}
	// A DISPLACED incarnation of dev-agent (lease held by inc-dev) is still
	// refused — the name-keyed check keeps its teeth.
	if _, err := s.ListPendingJobs(bearerCtx(jwtDev), &apipb.ListPendingJobsRequest{Group: "default", Incarnation: "inc-rival"}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("displaced dev poll: code = %v (err %v), want PermissionDenied", status.Code(err), err)
	}
}
