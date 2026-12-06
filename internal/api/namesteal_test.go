package api

// F-31 §4 — refuse to steal a live agent name. White-box tests of the
// LEGACY (pre-incarnation) registration-edge guard (assertNameContactClock):
// the judgment weighs THIS POD'S CONTACT CLOCK (the live entry's lastSeen),
// never the database's last_seen_at (which freezes at a dead agent's last
// beat and would condemn crash-recovery successors). Incarnated registrants
// are arbitrated by the shared name lease instead (namelease_test.go).

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	apipb "cdrom/internal/gen/cdrom/api/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// seedEntry plants a live entry for name with lastSeen at the given
// offset-from-now (positive = in the past).
func seedEntry(s *GRPCServer, name string, age time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live[name] = &liveAgent{name: name, group: "g", lastSeen: time.Now().Add(-age)}
}

// TestAssertNameUnknownPasses: no live entry ⇒ the name is available.
func TestAssertNameUnknownPasses(t *testing.T) {
	db := &fakeAgentDB{agentRows: map[string]*dbpb.Agent{}}
	s := guardServer(t, db, nil)
	if err := s.assertNameContactClock(context.Background(), "ghost"); err != nil {
		t.Fatalf("unknown name: got refusal %v, want pass", err)
	}
}

// TestAssertNameFreshIncumbentRefuses: a live entry younger than the margin
// ⇒ FailedPrecondition, BEFORE the database is touched (ordering matters:
// the refusal must not upsert the row).
func TestAssertNameFreshIncumbentRefuses(t *testing.T) {
	db := &fakeAgentDB{agentRows: map[string]*dbpb.Agent{}}
	s := guardServer(t, db, nil)
	seedEntry(s, "taken", 2*time.Second)
	err := s.assertNameContactClock(context.Background(), "taken")
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("fresh incumbent: code = %v, want FailedPrecondition (err %v)", status.Code(err), err)
	}
	if msg := status.Convert(err).Message(); !containsFold(msg, `"taken"`) {
		t.Errorf("refusal must name the incumbent; got %q", msg)
	}
	if db.regCalls != 0 {
		t.Errorf("refused registration must not reach the database (regCalls = %d)", db.regCalls)
	}
	// The incumbent's entry is UNTOUCHED by the refusal (no merge, no
	// overwrite): its clock still reads the seeded age.
	s.mu.Lock()
	entry := s.live["taken"]
	s.mu.Unlock()
	if entry == nil || time.Since(entry.lastSeen) < time.Second {
		t.Errorf("refusal disturbed the incumbent's live entry (lastSeen %v)", entry.lastSeen)
	}
}

// TestAssertNameStaleIncumbentAllows: an entry OLDER than the margin (a dead
// or departed incumbent) yields the name — the crash-recovery path.
func TestAssertNameStaleIncumbentAllows(t *testing.T) {
	db := &fakeAgentDB{agentRows: map[string]*dbpb.Agent{}}
	s := guardServer(t, db, nil)
	seedEntry(s, "departed", nameStealStalenessMargin+time.Second)
	if err := s.assertNameContactClock(context.Background(), "departed"); err != nil {
		t.Fatalf("stale incumbent: got refusal %v, want pass (takeover)", err)
	}
}

// TestAssertNameBoundaries pins the comparison edges: exactly at the margin
// the entry is STALE (allowed); one microsecond inside it is FRESH (refused).
func TestAssertNameBoundaries(t *testing.T) {
	for _, tc := range []struct {
		age    time.Duration
		refuse bool
	}{
		{nameStealStalenessMargin, false},                   // exactly at the margin: stale
		{nameStealStalenessMargin - time.Microsecond, true}, // inside: fresh
		{nameStealStalenessMargin + time.Minute, false},     // deep stale
		{0, true}, // brand new
	} {
		db := &fakeAgentDB{agentRows: map[string]*dbpb.Agent{}}
		s := guardServer(t, db, nil)
		seedEntry(s, "edge", tc.age)
		err := s.assertNameContactClock(context.Background(), "edge")
		got := err != nil && status.Code(err) == codes.FailedPrecondition
		if got != tc.refuse {
			t.Errorf("age %v: refuse = %v, want %v (err %v)", tc.age, got, tc.refuse, err)
		}
	}
}

// TestRegisterAgentEndToEnd_TwinAndCrash walks the PUBLIC handler:
//
//  1. A registers (clean slate) ⇒ success.
//  2. B (same name, a TWIN) registers moments later ⇒ REFUSED loudly
//     (FailedPrecondition) — the incident's headline behavior.
//  3. A's contact clock is aged past the margin (A crashes; nobody beats)
//     ⇒ B's retry SUCCEEDS (takeover) and the entry's clock is RESET.
//
// The fake DB's row carries an ANCIENT last_seen_at throughout: if the guard
// weighed the DATABASE stamp, step 1 would already refuse step 2's twin
// differently (or step 3 would depend on the row) — the test discriminates
// the memory-based judgment.
func TestRegisterAgentEndToEnd_TwinAndCrash(t *testing.T) {
	ancient := timestamppb.New(time.Now().AddDate(-1, 0, 0))
	db := &fakeAgentDB{
		agentRows: map[string]*dbpb.Agent{"twin": {Name: "twin", Group: "g", LastSeenAt: ancient}},
	}
	s := guardServer(t, db, nil)
	req := &apipb.RegisterAgentRequest{Name: "twin", Group: "g"}

	// 1. Clean slate: the FIRST registrant establishes the entry.
	if _, err := s.RegisterAgent(context.Background(), req); err != nil {
		t.Fatalf("initial registration: %v", err)
	}

	// 2. The twin arrives while the entry is fresh: refused, loud.
	_, err := s.RegisterAgent(context.Background(), req)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("twin registration: code = %v (err %v), want FailedPrecondition", status.Code(err), err)
	}

	// 3. Age the entry past the margin (simulate the incumbent going dark)
	// and retry: the name is YIELDED and the entry's clock is reset.
	seedEntry(s, "twin", nameStealStalenessMargin+time.Second)
	if _, err := s.RegisterAgent(context.Background(), req); err != nil {
		t.Fatalf("takeover after staleness: %v", err)
	}
	s.mu.Lock()
	recent := time.Since(s.live["twin"].lastSeen)
	s.mu.Unlock()
	if recent > time.Second {
		t.Errorf("takeover did not reset the contact clock (lastSeen %.2fs ago)", recent.Seconds())
	}
}

// containsFold reports whether hay contains needle ignoring case.
func containsFold(hay, needle string) bool {
	return strings.Contains(strings.ToLower(hay), strings.ToLower(needle))
}
