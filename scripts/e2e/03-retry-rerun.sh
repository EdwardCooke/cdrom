#!/usr/bin/env bash
#
# 03-retry-rerun.sh — F-04: retry policy and re-run of a finished job.
#
# Boots the stack (with an agent) and verifies:
#   1. a job whose single step always fails, with a retry policy of
#      max_attempts 2 (so it runs at most 3 times: 1 initial + 2 retries)
#      and a 1s backoff, is re-dispatched by the scheduler's retry loop
#      after each failure until it exhausts its budget, after which it stays
#      failed with attempt 3;
#   2. a finished job (the successful shell job submitted first) can be
#      re-run for a fresh execution: it is reset to pending with a fresh
#      attempt (attempt back to 1) and re-dispatched, so the agent runs it
#      again.
#
# Usage: scripts/e2e/03-retry-rerun.sh
#
# Requires: the built binaries in ./bin (run `make build` first), curl, and
# jq. The script always tears the stack down and removes its temp directory
# on exit, even on failure.

set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

e2e_boot_stack with-agent

# --- a successful job to re-run later ---------------------------------------
log ">> submitting a shell job to re-run later"
SHELL_BODY=$(cat <<EOF
{
  "name": "e2e-rerun-job",
  "target_group": "default",
  "spec": {
    "steps": [
      {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo step1: plain command"]}}}
    ]
  }
}
EOF
)
SHELL_JOB_ID=$(e2e_submit_job "$SHELL_BODY")
log ">> shell job id: $SHELL_JOB_ID"
e2e_wait_for "$WORK/agent.log" 'job succeeded' 'job success'

# --- verify a job with a retry policy is re-dispatched up to its limit (F-04) ---
# A job whose single step always fails, with a retry policy of max_attempts 2
# (so it runs at most 3 times: 1 initial + 2 retries) and a 1s backoff. The
# scheduler's retry loop re-dispatches it after each failure until it exhausts
# its budget, after which it stays failed with attempt 3.
log ">> submitting a failing job with a retry policy"
RETRY_BODY=$(cat <<EOF
{
  "name": "e2e-retry-job",
  "target_group": "default",
  "spec": {
    "retry": {"max_attempts": 2, "backoff": "1s"},
    "steps": [
      {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo retry attempt; exit 1"]}}}
    ]
  }
}
EOF
)
RETRY_JOB_ID=$(e2e_submit_job "$RETRY_BODY")
log ">> retry job id: $RETRY_JOB_ID"

# The retry loop (5s tick) re-dispatches the job after each failure, with a 1s
# backoff, until it has used its 2 retries (3 total attempts). Poll until the
# job is failed with attempt 3 (retries exhausted). The transient failed states
# after attempts 1 and 2 carry attempt 1 and 2, so only the final exhausted
# state matches both status=failed and attempt=3.
log ">> waiting for the job to exhaust its retries (failed, attempt 3)"
RETRY_FINAL=""
for i in $(seq 1 200); do
  RETRY_FINAL=$(curl -s "http://127.0.0.1:8080/api/jobs/$RETRY_JOB_ID")
  if [ "$(printf '%s' "$RETRY_FINAL" | jq -r '.status')" = "4" ] \
    && [ "$(printf '%s' "$RETRY_FINAL" | jq -r '.attempt')" = "3" ]; then
    break
  fi
  sleep 0.2
done
log "   $RETRY_FINAL"
[ "$(printf '%s' "$RETRY_FINAL" | jq -r '.status')" = "4" ] \
  || { echo ">> retry job did not reach status=failed" >&2; exit 1; }
[ "$(printf '%s' "$RETRY_FINAL" | jq -r '.attempt')" = "3" ] \
  || { echo ">> retry job did not exhaust its retries (attempt != 3)" >&2; exit 1; }

# --- verify a finished job can be re-run for a fresh execution (F-04) -------
# Re-run the successful shell job: it is reset to pending with a fresh attempt
# (attempt back to 1) and re-dispatched, so the agent runs it again. Under F-04
# log HISTORY the re-run ARCHIVES the outgoing attempt's logs (their records
# are renamed "<name>#<gen>" and sealed), so the fresh attempt's job.log is a
# NEW blob: assert the PREVIOUS attempt's output survived in the archived
# record, and that the fresh execution wrote its own step-1 line into the
# canonical job.log.
log ">> re-running the shell job"
OLD_STEP1_LINES=$(curl -s "http://127.0.0.1:8080/api/jobs/$SHELL_JOB_ID/logs/job.log" | grep -c 'step1: plain command' || true)
[ "${OLD_STEP1_LINES:-0}" -ge 1 ] \
  || { echo ">> precondition: original job.log lacks the step-1 line" >&2; exit 1; }
RERUN_RESPONSE=$(curl -s -X POST "http://127.0.0.1:8080/api/jobs/$SHELL_JOB_ID/rerun")
log "   $RERUN_RESPONSE"
RERUN_JOB_ID=$(printf '%s' "$RERUN_RESPONSE" | jq -r '.id')

# Wait for the agent to execute the job a second time (a fresh step-1 line in
# the CANONICAL job.log — the archived attempt's copy is unreachable there).
log ">> waiting for the re-run to execute"
for i in $(seq 1 100); do
  STEP1_FRESH=$(curl -s "http://127.0.0.1:8080/api/jobs/$RERUN_JOB_ID/logs/job.log" | grep -c 'step1: plain command' || true)
  if [ "${STEP1_FRESH:-0}" -ge 1 ]; then
    break
  fi
  sleep 0.2
done
STEP1_FRESH=$(curl -s "http://127.0.0.1:8080/api/jobs/$RERUN_JOB_ID/logs/job.log" | grep -c 'step1: plain command' || true)
[ "${STEP1_FRESH:-0}" -ge 1 ] \
  || { echo ">> re-run did not produce a fresh execution" >&2; exit 1; }

# The OUTGOING attempt's logs must SURVIVE as archived history (F-04 log
# history): the listing gains a "#<gen>" record whose bytes still carry the
# ORIGINAL step-1 line.
log ">> verifying the previous attempt's logs were archived"
ARCHIVED_LINE=""
for i in $(seq 1 50); do
  ARCHIVED_NAME=$(curl -s "http://127.0.0.1:8080/api/jobs/$RERUN_JOB_ID/logs" \
    | jq -r '[.[].name | select(test("#[0-9]+$"))][0] // empty')
  if [ -n "$ARCHIVED_NAME" ]; then
    ARCHIVED_LINE=$(curl -s "http://127.0.0.1:8080/api/jobs/$RERUN_JOB_ID/logs/$ARCHIVED_NAME" | grep -c 'step1: plain command' || true)
    if [ "${ARCHIVED_LINE:-0}" -ge 1 ]; then
      break
    fi
  fi
  sleep 0.2
done
[ -n "$ARCHIVED_NAME" ] \
  || { echo ">> re-run did not archive the previous attempt's logs (no #<gen> record)" >&2; exit 1; }
[ "${ARCHIVED_LINE:-0}" -ge 1 ] \
  || { echo ">> archived record lost the previous attempt's output" >&2; exit 1; }
log "   archived: $ARCHIVED_NAME ($ARCHIVED_LINE step-1 line(s))"

# Verify the re-run completed as succeeded with the attempt reset to 1.
RERUN_FINAL=""
for i in $(seq 1 100); do
  RERUN_FINAL=$(curl -s "http://127.0.0.1:8080/api/jobs/$RERUN_JOB_ID")
  if [ "$(printf '%s' "$RERUN_FINAL" | jq -r '.status')" = "3" ] \
    && [ "$(printf '%s' "$RERUN_FINAL" | jq -r '.attempt')" = "1" ]; then
    break
  fi
  sleep 0.2
done
log "   $RERUN_FINAL"
[ "$(printf '%s' "$RERUN_FINAL" | jq -r '.status')" = "3" ] \
  || { echo ">> re-run did not reach status=succeeded" >&2; exit 1; }

log ">> 03-retry-rerun PASSED"
