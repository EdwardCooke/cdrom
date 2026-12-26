#!/usr/bin/env bash
#
# 30-parked-gates.sh — F-13.1: parked gates (gates cost no residency).
#
# Boots the stack (with an agent) and verifies:
#   1. A MID-JOB gate EVAPORATES its worker: the job runs its pre-gate step,
#      pauses at the approval gate (status 8), and after the grace window
#      (park_after: 2s) the worker DETACHES — the job flips to PARKED
#      (status 10) and NO process remains for it.
#   2. Approving the parked job WAKES it: the scheduler nudges the agents,
#      the resume worker replays from the gate (the pre-gate step is NOT
#      re-run — its output appears exactly ONCE), the gate evaluates as
#      approved, the post-gate step runs, and the job succeeds.
#   3. A LEADING-EDGE gate synthesizes at dispatch: a job whose FIRST step is
#      an approval gate is held at awaiting_approval (status 8) with NO
#      worker ever spawned; approving it flips the job to pending and it
#      dispatches normally (the full spec runs, including the gate step).
#
# Usage: scripts/e2e/30-parked-gates.sh
#
# Requires: the built binaries in ./bin (run `make build` first), curl, and
# jq. The script always tears the stack down and removes its temp directory
# on exit, even on failure.

set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

e2e_boot_stack with-agent

# --- verify a mid-job gate parks the job (F-13.1) --------------------------
log ">> submitting a job with a mid-job approval gate (park_after: 2s)"
PARK_BODY=$(cat <<EOF
{
  "name": "e2e-park-job",
  "target_group": "default",
  "spec": {
    "steps": [
      {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo park: pre-gate step"]}}},
      {"type": "approval", "params": {"message": {"string": "release {{ .job.Name }} now"}, "park_after": {"string": "2s"}}},
      {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo park: post-gate step"]}}}
    ]
  }
}
EOF
)
PARK_JOB_ID=$(e2e_submit_job "$PARK_BODY")
log ">> park job id: $PARK_JOB_ID"

# The worker runs the pre-gate step, reports the gate (status 8), waits out
# the 2s grace window, checkpoints the execution, and DETACHES: the job
# flips to PARKED (status 10).
log ">> waiting for the job to PARK at the gate (status 10)"
PARKED=$(e2e_wait_for_status "$PARK_JOB_ID" 10 'job parked at the gate')
log "   $PARKED"
# The gate's message was rendered against the job's condition context.
[ "$(printf '%s' "$PARKED" | jq -r '.approval_message')" = "release e2e-park-job now" ] \
  || { echo ">> parked job's approval message was not rendered" >&2; exit 1; }

# Approve the parked job: the decision is recorded, the job STAYS parked
# momentarily (the orchestrator owns the wake), then the nudge spawns the
# resume worker and the job runs to completion.
log ">> approving the parked job"
APPROVE_RESPONSE=$(curl -s -X POST "http://127.0.0.1:8080/api/jobs/$PARK_JOB_ID/approve" \
  -H 'Content-Type: application/json' \
  -d '{"reason": "lgtm"}')
log "   $APPROVE_RESPONSE"

log ">> waiting for the resumed job to succeed"
PARKED_FINAL=$(e2e_wait_for_status "$PARK_JOB_ID" 3 'job succeeded after resume')
log "   $PARKED_FINAL"
[ "$(printf '%s' "$PARKED_FINAL" | jq -r '.approval_decision')" = "approved" ] \
  || { echo ">> approval decision was not recorded as approved" >&2; exit 1; }
# The post-gate step ran only because the gate was approved.
e2e_wait_for_job "$PARK_JOB_ID" 'park: post-gate step' 'post-gate step output'
# The pre-gate step ran EXACTLY ONCE (the resume replays from the gate; it
# does NOT re-run prior steps). Count its OUTPUT lines in the combined log
# (the shell preamble echoes the command too — `│ park: ...` matches only
# the actual output line, not the `$ sh -c echo ...` preamble).
PRE_COUNT=$(curl -s --max-time 5 "http://127.0.0.1:8080/api/jobs/$PARK_JOB_ID/logs/job.log" \
  | grep -c '│ park: pre-gate step' || true)
[ "$PRE_COUNT" = "1" ] \
  || { echo ">> pre-gate step ran $PRE_COUNT times, want exactly 1 (no re-run on resume)" >&2; exit 1; }

# --- verify a leading-edge gate synthesizes at dispatch (F-13.1) -----------
log ">> submitting a job whose FIRST step is an approval gate"
LEAD_BODY=$(cat <<EOF
{
  "name": "e2e-leading-job",
  "target_group": "default",
  "spec": {
    "steps": [
      {"type": "approval", "params": {"message": {"string": "lead {{ .job.Name }} please"}}},
      {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo lead: after-gate step"]}}}
    ]
  }
}
EOF
)
LEAD_JOB_ID=$(e2e_submit_job "$LEAD_BODY")
log ">> leading job id: $LEAD_JOB_ID"

# The dispatch path synthesizes the leading-edge gate: the job is held at
# awaiting_approval (status 8) with NO worker ever spawned.
log ">> waiting for the job to be held at its leading-edge gate (status 8)"
LEAD_HELD=$(e2e_wait_for_status "$LEAD_JOB_ID" 8 'job held at leading-edge gate')
log "   $LEAD_HELD"
[ "$(printf '%s' "$LEAD_HELD" | jq -r '.approval_message')" = "lead e2e-leading-job please" ] \
  || { echo ">> leading gate's message was not rendered" >&2; exit 1; }

# Approve the leading-edge gate: the job flips to pending and dispatches
# normally — the worker spawns and runs the FULL spec (the gate step itself
# included; its decision is already durable, so it proceeds immediately).
log ">> approving the leading-edge gate"
LEAD_APPROVE=$(curl -s -X POST "http://127.0.0.1:8080/api/jobs/$LEAD_JOB_ID/approve" \
  -H 'Content-Type: application/json' \
  -d '{}')
log "   $LEAD_APPROVE"

log ">> waiting for the leading-edge job to succeed"
LEAD_FINAL=$(e2e_wait_for_status "$LEAD_JOB_ID" 3 'leading-edge job succeeded')
log "   $LEAD_FINAL"
e2e_wait_for_job "$LEAD_JOB_ID" 'lead: after-gate step' 'after-gate step output'

log "== 30-parked-gates PASSED"
