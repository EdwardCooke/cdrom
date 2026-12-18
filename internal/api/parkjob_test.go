package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	apipb "cdrom/internal/gen/cdrom/api/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// forgeJobToken builds a syntactically-valid JWT carrying the given claims.
// The API's job-token auth is DISABLED in these tests (checkJobToken is a
// no-op), but the agent_name claim is read UNSIGNED from the payload —
// exactly as the production path does after signature verification.
func forgeJobToken(t *testing.T, claims map[string]any) string {
	t.Helper()
	enc := func(v any) string {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal claim: %v", err)
		}
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	header := enc(map[string]any{"alg": "RS256", "typ": "JWT"})
	payload := enc(claims)
	return header + "." + payload + "." + enc("sig")
}

// withBearer decorates ctx with the Authorization metadata the API's
// bearerToken extractor reads.
func withBearer(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
}

// startRunningExecution puts a job into the RUNNING pose with an execution
// planted for agentName: the job targets a group (so StartJobExecution
// accepts it), the agent is registered in that group, and the start is the
// sanctioned execution-insertion verb.
func startRunningExecution(t *testing.T, db dbpb.DatabaseClient, jobID int64, groupName, agentName string) {
	t.Helper()
	ctx := context.Background()
	if _, err := db.RegisterAgent(ctx, &dbpb.RegisterAgentRequest{Name: agentName, Group: groupName}); err != nil {
		t.Fatalf("RegisterAgent: %v", err)
	}
	if _, err := db.UpdateJob(ctx, &dbpb.UpdateJobRequest{
		Id: jobID, Status: dbpb.JobStatus_JOB_STATUS_RUNNING, StartedAt: timestamppb.Now(),
	}); err != nil {
		t.Fatalf("UpdateJob: %v", err)
	}
	resp, err := db.StartJobExecution(ctx, &dbpb.StartJobExecutionRequest{
		JobId: jobID, AgentName: agentName,
	})
	if err != nil {
		t.Fatalf("StartJobExecution: %v", err)
	}
	if !resp.GetStarted() {
		t.Fatal("StartJobExecution did not start, want started=true")
	}
}

// TestParkJobExecutionDerivesAgentAndParks verifies the F-13.1 park verb:
// the worker presents a job token carrying its agent_name claim; the API
// derives the agent from the claim and forwards the checkpoint to the
// Database service — the execution + job flip to PARKED.
func TestParkJobExecutionDerivesAgentAndParks(t *testing.T) {
	db := startDBServer(t)
	api := startAPIServer(t, nil, nil, db)
	ctx := context.Background()

	job, err := db.CreateJob(ctx, &dbpb.CreateJobRequest{Name: "tf-plan-apply", TargetGroup: "devs"})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	startRunningExecution(t, db, job.GetId(), "devs", "dev-agent")

	token := forgeJobToken(t, map[string]any{
		"job_id":     strconv.FormatInt(job.GetId(), 10),
		"agent_name": "dev-agent",
	})
	resp, err := api.ParkJobExecution(withBearer(ctx, token), &apipb.ParkJobExecutionRequest{
		JobId:    job.GetId(),
		GateStep: "approve",
		StepResults: []*dbpb.StepResult{{
			Name: "plan", Status: dbpb.StepStatus_STEP_STATUS_SUCCEEDED,
			Outputs: map[string]string{"changes": "1 to destroy"},
		}},
	})
	if err != nil {
		t.Fatalf("ParkJobExecution: %v", err)
	}
	if !resp.GetParked() {
		t.Fatal("park did not win, want parked=true")
	}
	fetched, err := db.GetJob(ctx, &dbpb.GetJobRequest{Id: job.GetId()})
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if fetched.GetStatus() != dbpb.JobStatus_JOB_STATUS_PARKED {
		t.Errorf("job status = %v, want PARKED", fetched.GetStatus())
	}
	// The execution carries the checkpoint (the resume directive's fuel).
	execs, err := db.ListJobExecutions(ctx, &dbpb.ListJobExecutionsRequest{JobId: job.GetId()})
	if err != nil {
		t.Fatalf("ListJobExecutions: %v", err)
	}
	var parkedExec bool
	for _, ex := range execs.GetExecutions() {
		if ex.GetAgentName() == "dev-agent" && ex.GetStatus() == dbpb.JobStatus_JOB_STATUS_PARKED {
			parkedExec = true
			if cp := ex.GetParkCheckpoint(); cp == nil || cp.GetGateStep() != "approve" || len(cp.GetStepResults()) != 1 {
				t.Errorf("park checkpoint = %+v, want gate approve + the plan step", cp)
			}
		}
	}
	if !parkedExec {
		t.Error("no PARKED execution for dev-agent after the park")
	}
}

// TestParkJobExecutionMissingAgentClaim verifies the refusal: a token with no
// agent_name claim cannot be attributed, so the park is refused (the worker
// would otherwise strand a RUNNING execution with no owner).
func TestParkJobExecutionMissingAgentClaim(t *testing.T) {
	db := startDBServer(t)
	api := startAPIServer(t, nil, nil, db)
	ctx := context.Background()

	job, err := db.CreateJob(ctx, &dbpb.CreateJobRequest{Name: "no-attribution"})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	token := forgeJobToken(t, map[string]any{"job_id": strconv.FormatInt(job.GetId(), 10)})
	_, err = api.ParkJobExecution(withBearer(ctx, token), &apipb.ParkJobExecutionRequest{
		JobId: job.GetId(), GateStep: "approve",
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("error = %v, want FailedPrecondition", err)
	}
}

// TestGetJobAttachResumeDirective verifies the F-13.1 directive attachment:
// a GetJob for a PARKED job whose gate was APPROVED carries the resume
// directive (the checkpoint — gate step + recorded step results + banked
// elapsed time); an UNDECIDED parked job carries none.
func TestGetJobAttachResumeDirective(t *testing.T) {
	db := startDBServer(t)
	api := startAPIServer(t, nil, nil, db)
	ctx := context.Background()

	job, err := db.CreateJob(ctx, &dbpb.CreateJobRequest{Name: "tf-resume-claim", TargetGroup: "devs"})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	startRunningExecution(t, db, job.GetId(), "devs", "dev-agent")
	if _, err := db.ParkExecution(ctx, &dbpb.ParkExecutionRequest{
		JobId: job.GetId(), AgentName: "dev-agent", GateStep: "approve",
		StepResults: []*dbpb.StepResult{{Name: "plan", Status: dbpb.StepStatus_STEP_STATUS_SUCCEEDED}},
	}); err != nil {
		t.Fatalf("ParkExecution: %v", err)
	}

	// UNDECIDED: no directive yet.
	token := forgeJobToken(t, map[string]any{
		"job_id":     strconv.FormatInt(job.GetId(), 10),
		"agent_name": "dev-agent",
	})
	undecided, err := api.GetJob(withBearer(ctx, token), &apipb.GetJobRequest{Id: job.GetId()})
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if undecided.GetResumeDirective() != nil {
		t.Error("undecided parked job carries a resume directive, want none")
	}

	// APPROVE: the directive rides the claim.
	if _, err := db.ResolveApproval(ctx, &dbpb.ResolveApprovalRequest{
		JobId: job.GetId(), Decision: "approved", Actor: "alice", DecidedAt: timestamppb.Now(),
	}); err != nil {
		t.Fatalf("ResolveApproval: %v", err)
	}
	resumed, err := api.GetJob(withBearer(ctx, token), &apipb.GetJobRequest{Id: job.GetId()})
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	cp := resumed.GetResumeDirective()
	if cp == nil {
		t.Fatal("approved parked job carries no resume directive")
	}
	if cp.GetGateStep() != "approve" || len(cp.GetStepResults()) != 1 {
		t.Errorf("directive = %+v, want gate approve + the plan step", cp)
	}

	// MID-RESUME (the timing window that motivated the checkpoint-keyed
	// eligibility): the resume start flips the execution back to RUNNING
	// BEFORE the resume worker claims its payload — the directive must STILL
	// ride the claim (else the worker re-runs the whole spec).
	if _, err := db.StartJobExecution(ctx, &dbpb.StartJobExecutionRequest{
		JobId: job.GetId(), AgentName: "dev-agent", Resume: true,
	}); err != nil {
		t.Fatalf("StartJobExecution(resume): %v", err)
	}
	midResume, err := api.GetJob(withBearer(ctx, token), &apipb.GetJobRequest{Id: job.GetId()})
	if err != nil {
		t.Fatalf("GetJob mid-resume: %v", err)
	}
	if midResume.GetResumeDirective() == nil {
		t.Error("mid-resume claim carries no directive; the resume worker would re-run the spec")
	}
}

// TestParkJobExecutionImmunity verifies F-05 immunity at the API edge: a
// park for a job with no running execution is a no-op (parked=false), not an
// error.
func TestParkJobExecutionImmunity(t *testing.T) {
	db := startDBServer(t)
	api := startAPIServer(t, nil, nil, db)
	ctx := context.Background()

	job, err := db.CreateJob(ctx, &dbpb.CreateJobRequest{Name: "too-late"})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	token := forgeJobToken(t, map[string]any{
		"job_id":     strconv.FormatInt(job.GetId(), 10),
		"agent_name": "dev-agent",
	})
	resp, err := api.ParkJobExecution(withBearer(ctx, token), &apipb.ParkJobExecutionRequest{
		JobId: job.GetId(), GateStep: "approve",
	})
	if err != nil {
		t.Fatalf("ParkJobExecution: %v", err)
	}
	if resp.GetParked() {
		t.Error("park reported parked=true with no running execution, want false (immunity)")
	}
}
