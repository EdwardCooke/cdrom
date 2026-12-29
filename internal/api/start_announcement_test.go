package api

// Regression test for the pending→running announcement: the Database start
// transaction flips the job row, but no status report follows until the
// worker finishes — so GRPCServer.StartJobExecution announces the flip
// itself (local hub fan-out + shared event log), or the UIs sit on
// "pending" until the job ends.

import (
	"context"
	"testing"

	oidc "github.com/coreos/go-oidc/v3/oidc"
	"google.golang.org/grpc"

	apipb "cdrom/internal/gen/cdrom/api/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
	idppb "cdrom/internal/gen/cdrom/idp/v1"
)

// fakeIdP answers only MintJobToken (the sole IdP call StartJobExecution
// makes); every other method panics via the embedded nil interface.
type fakeIdP struct {
	idppb.IdPClient
}

func (fakeIdP) MintJobToken(_ context.Context, _ *idppb.MintJobTokenRequest, _ ...grpc.CallOption) (*idppb.MintJobTokenResponse, error) {
	return &idppb.MintJobTokenResponse{AccessToken: "test-job-token"}, nil
}

// TestStartJobExecutionAnnouncesRunning verifies a successful start publishes
// a running job_status event to the hub AND appends one to the shared event
// log (marked published, so the tail loop does not fan it out twice).
func TestStartJobExecutionAnnouncesRunning(t *testing.T) {
	db := startDBServer(t)
	hub := NewEventHub()
	events, cancel := hub.Subscribe()
	defer cancel()

	server := NewGRPCServer(db, nil, hub, &JobTokenAuth{verifier: &oidc.IDTokenVerifier{}, idp: fakeIdP{}}, nil, quietLog())
	ctx := context.Background()

	job, err := db.CreateJob(ctx, &dbpb.CreateJobRequest{Name: "next-job", TargetGroup: "devs"})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	if _, err := db.RegisterAgent(ctx, &dbpb.RegisterAgentRequest{Name: "dev-agent", Group: "devs"}); err != nil {
		t.Fatalf("RegisterAgent: %v", err)
	}

	resp, err := server.StartJobExecution(ctx, &apipb.StartJobExecutionRequest{
		JobId:     job.GetId(),
		AgentName: "dev-agent",
	})
	if err != nil {
		t.Fatalf("StartJobExecution: %v", err)
	}
	if !resp.GetStarted() {
		t.Fatal("StartJobExecution did not start, want started=true")
	}

	select {
	case ev := <-events:
		if ev.Type != EventJobStatus || ev.JobID != job.GetId() || ev.Status != "running" {
			t.Errorf("hub event = %+v, want job_status running for job %d", ev, job.GetId())
		}
	default:
		t.Fatal("no hub event after start, want a running job_status")
	}

	// The shared log carries the same announcement (other pods fan it out).
	tail, err := db.TailEvents(ctx, &dbpb.TailEventsRequest{Cursor: 0, Limit: 100})
	if err != nil {
		t.Fatalf("TailEvents: %v", err)
	}
	found := false
	for _, event := range tail.GetEvents() {
		if event.GetName() == "job_status" && event.GetPayload() != "" {
			found = true
			if !server.wasPublished(event.GetId()) {
				t.Errorf("event %d not marked published (tail would duplicate it)", event.GetId())
			}
		}
	}
	if !found {
		t.Fatal("no job_status event appended to the shared event log")
	}
}
