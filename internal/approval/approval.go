// Package approval provides the API-backed implementation of the executor's
// Approval interface: it lets a step handler pause a job at an approval gate
// (F-13) by reporting the job as awaiting approval (with a message shown to
// the user) and polling the API for the gate's decision (approved or rejected).
//
// Both the long-lived agent and the ephemeral worker use it: each sets it in
// the executor's context (via executor.ContextWithApproval) before running a
// job's spec, so a step handler (the built-in "approval" handler) can pause the
// job at a gate. It is the single shared implementation, so the agent and
// agent do not each carry a copy.
package approval

import (
	"context"

	"cdrom/internal/executor"
	apipb "cdrom/internal/gen/cdrom/api/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
	"cdrom/internal/grpcutil"
)

// Gate is the API-backed implementation of executor.Approval. It reports the
// job as awaiting approval (via the API's ReportJobStatus) and polls the gate's
// decision (via the API's CheckApproval), presenting the job's own token on
// both calls.
type Gate struct {
	api   apipb.APIClient
	jobID int64
	token string
}

// New builds a Gate for job, presenting token on its API calls.
func New(api apipb.APIClient, jobID int64, token string) *Gate {
	return &Gate{api: api, jobID: jobID, token: token}
}

// ReportAwaitingApproval implements executor.Approval: it reports the job as
// awaiting approval (F-13), carrying the message shown to the user and the
// gate's approver references + quorum depth (F-27). The API persists the
// status, message, and gate info on the job so the UI can show the gate and
// the decision-time authorization can resolve the authorized set.
func (g *Gate) ReportAwaitingApproval(ctx context.Context, message string, gate executor.GateInfo) error {
	_, err := g.api.ReportJobStatus(grpcutil.WithBearerToken(ctx, g.token), &apipb.ReportJobStatusRequest{
		JobId:             g.jobID,
		Status:            dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL,
		ApprovalMessage:   message,
		ApprovalApprovers: gate.Approvers,
		ApprovalQuorum:    int32(gate.Quorum),
		ApprovalStep:      gate.Step,
	})
	return err
}

// CheckApproval implements executor.Approval: it asks the API for the current
// state of the job's approval gate (F-13) — whether it has been resolved
// (approved or rejected) or whether the job has been cancelled.
func (g *Gate) CheckApproval(ctx context.Context) (executor.CheckApprovalResult, error) {
	resp, err := g.api.CheckApproval(grpcutil.WithBearerToken(ctx, g.token), &apipb.CheckApprovalRequest{
		JobId: g.jobID,
	})
	if err != nil {
		return executor.CheckApprovalResult{}, err
	}
	return executor.CheckApprovalResult{
		Resolved:  resp.GetResolved(),
		Decision:  resp.GetDecision(),
		Actor:     resp.GetActor(),
		Reason:    resp.GetReason(),
		Cancelled: resp.GetCancelled(),
	}, nil
}

// Park implements executor.ParkSupport (F-13.1): it checkpoints the execution
// at the approval gate through the API (which forwards it to the Database
// service's ParkExecution — the execution + job flip to PARKED, the
// checkpoint becoming the resume directive's fuel), presenting the job's own
// token. It returns whether the park won the race (false when a decision or a
// terminal report landed first — the caller then obeys the decision instead of
// detaching).
func (g *Gate) Park(ctx context.Context, gateStep string, stepResults []executor.StepResult) (bool, error) {
	results := make([]*dbpb.StepResult, 0, len(stepResults))
	for _, sr := range stepResults {
		results = append(results, &dbpb.StepResult{
			Name:    sr.Name,
			Status:  stepStatusToProto(sr.Status),
			Error:   sr.Error,
			Outputs: sr.Outputs,
		})
	}
	resp, err := g.api.ParkJobExecution(grpcutil.WithBearerToken(ctx, g.token), &apipb.ParkJobExecutionRequest{
		JobId:       g.jobID,
		GateStep:    gateStep,
		StepResults: results,
	})
	if err != nil {
		return false, err
	}
	return resp.GetParked(), nil
}

// stepStatusToProto maps the executor's step status onto the wire enum.
func stepStatusToProto(status executor.StepStatus) dbpb.StepStatus {
	switch status {
	case executor.StepStatusSucceeded:
		return dbpb.StepStatus_STEP_STATUS_SUCCEEDED
	case executor.StepStatusFailed:
		return dbpb.StepStatus_STEP_STATUS_FAILED
	case executor.StepStatusSkipped:
		return dbpb.StepStatus_STEP_STATUS_SKIPPED
	case executor.StepStatusTimedOut:
		return dbpb.StepStatus_STEP_STATUS_TIMED_OUT
	default:
		return dbpb.StepStatus_STEP_STATUS_UNSPECIFIED
	}
}
