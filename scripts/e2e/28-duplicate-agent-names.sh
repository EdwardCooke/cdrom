#!/usr/bin/env bash
#
# 28-duplicate-agent-names.sh — F-31 §4: refuse to steal a live agent name.
#
# The agent name is the SOLE identity axis (dispatch, credentials,
# attribution, barriers, metrics). Two agents claiming the same name destroy
# each other (watch-eviction flapping, merged forensics, conflicting metric
# series). The cure is POLICY at the registration edge: while the incumbent's
# contact with THIS API pod is FRESH (younger than the staleness margin,
# 3 × the 10 s heartbeat), a re-registrant is refused LOUDLY at boot
# (FailedPrecondition naming the incumbent); once the incumbent departs
# (crash/deregistration — its stream tears and/or its contact clock ages
# past the margin), the name is YIELDED and the retry takes over.
#
# Proved here (PATIENCE FOR PRESENCE, IMMUTABILITY FOR MEASURE, DURABLE
# MEDIA FOR VERDICTS — the DEDICATED agents' logs are exception-grade
# reliable: the worker's stderr IS the agent's log fd, so checks against
# them are HARD):
#
#   A. TWIN ASSAULT — incumbent "twin-dupe" (group dupgrp) is up; the twin
#      (same name/group, its own COPY of the credential file — the realistic
#      cloned-image case; the system cannot cryptographically distinguish
#      the holders, so policy refuses) is launched. The twin's log carries
#      the refusal ("held by a live agent") and it keeps retrying; the
#      incumbent is UNDISTURBED — a job submitted to the group is launched
#      BY THE INCUMBENT (worker-launch line in the incumbent's log) and
#      reaches SUCCEEDED.
#   B. CRASH + SUCCESSION — the incumbent is SIGKILLed (no deregister, no
#      farewell). Its sudden death tears the watch stream (TCP RST ⇒ the
#      API's stream-close erases its live entry); even where the RST is
#      unseen (partitioned/zombie socket), the entry's contact clock ages
#      past the staleness margin (30 s) and the name is YIELDED. The twin's
#      resilient registration (capped 10 s backoff) TAKES OVER: its log
#      flips to "registered", and a second job submitted to the group
#      reaches SUCCEEDED under the successor.
#
# Timing: the succession wait budgets 90 s (worst case = margin + retry
# slack; typical case = one retry after the RST erase). The margin is
# deliberately conservative toward ALLOWING takeover: a wrongly refused
# successor simply waits for the next retry (this scenario demonstrates
# the refusal; the unit tests pin the margin's edges).
#
# Usage: scripts/e2e/28-duplicate-agent-names.sh
#
# Requires: the built binaries in ./bin (run `make build` first), curl, jq.

set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

e2e_boot_stack with-agent

DUPE_NAME=twin-dupe
DUPE_GROUP=dupgrp
A_LOG="$WORK/dupe-a.log"
B_LOG="$WORK/dupe-b.log"

# --- helpers -----------------------------------------------------------------

wait_pattern() { # wait_pattern FILE PATTERN DESCRIPTION [TIMEOUT_SEC]
  local file="$1" pat="$2" desc="$3" timeout="${4:-45}"
  local deadline=$(( $(date +%s) + timeout ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if grep -qaE "$pat" "$file" 2>/dev/null; then return 0; fi
    sleep 0.5
  done
  echo ">> $desc: pattern '$pat' never appeared in $file" >&2
  tail -n 25 "$file" >&2 || true
  exit 1
}

launch_twin() { # launch_twin CREDFILE LOGFILE -> pid on stdout
  env CDROM_AGENT_NAME="$DUPE_NAME" \
      CDROM_AGENT_GROUP="$DUPE_GROUP" \
      CDROM_AGENT_CREDENTIAL_FILE="$1" \
      CDROM_AGENT_WORKER_BINARY="$BIN/worker" \
      CDROM_LOG_FORMAT=text \
      "$BIN/agent" >"$2" 2>&1 &
  PIDS+=($!)
  printf '%s' "$!"
}

submit_echo_job() { # submit_echo_job NAME -> job id
  local name="$1"
  e2e_submit_job "$(cat <<EOF
{
  "name": "$name",
  "target_group": "$DUPE_GROUP",
  "spec": {
    "steps": [
      {
        "params": {
          "command": { "string": "sh" },
          "args": { "strings": [ "-c", "sleep 1; echo $name-done" ] }
        }
      }
    ]
  }
}
EOF
)"
}

# --- provision: the twin holds a COPY of the incumbent's credential ---------
# (realistic cloned-image case; the credential is a FILE that can be copied,
# so the system cannot distinguish the holders — the refusal is policy).
e2e_issue_agent_credential "$DUPE_NAME" "$WORK/dupe-a.cred" >/dev/null
cp "$WORK/dupe-a.cred" "$WORK/dupe-b.cred"

# === PHASE A — TWIN ASSAULT ===================================================
log ">> PHASE A: launching the incumbent, then the twin (same name/group)"
A_PID=$(launch_twin "$WORK/dupe-a.cred" "$A_LOG")
wait_pattern "$A_LOG" 'msg="agent: registered"' "incumbent registered" 30
log ">> incumbent up (pid $A_PID)"

B_PID=$(launch_twin "$WORK/dupe-b.cred" "$B_LOG")
wait_pattern "$B_LOG" 'held by a live agent' "twin refused loudly at boot" 30
log ">> twin REFUSED (FailedPrecondition, names the incumbent); it keeps retrying"

# The incumbent is UNDISTURBED: a job to the group is launched BY IT and
# succeeds. (Attribution is by name — both incarnations ARE the name; the
# discriminator is WHICH PROCESS launched the worker.)
JA=$(submit_echo_job "dupe-assault")
log ">> job id: $JA"
wait_pattern "$A_LOG" "msg=\"agent: worker launched\" job=${JA}" "incumbent launched the job despite the twin" 30
e2e_wait_for_status "$JA" 3 "assault-era job succeeded (incumbent undisturbed)"
log ">> PHASE A PASSED (refusal loud at boot; incumbent's stream + work intact)"

# === PHASE B — CRASH + SUCCESSION ============================================
log ">> PHASE B: SIGKILLing the incumbent (its stream tears; the name goes dark);"
log ">> the twin's retry must take over the name"
T0=$(date +%s)
kill -9 "$A_PID"
wait_pattern "$B_LOG" 'msg="agent: registered"' "successor took over the name" 90
log ">> successor registered at T+$(( $(date +%s) - T0 )) (margin 30 s + retry slack)"

JB=$(submit_echo_job "dupe-succession")
log ">> job id: $JB"
wait_pattern "$B_LOG" "msg=\"agent: worker launched\" job=${JB}" "successor launched the job" 30
e2e_wait_for_status "$JB" 3 "succession-era job succeeded (took over cleanly)"
log ">> PHASE B PASSED (dead name yielded; the retry settled by taking over)"

log ">> 28-duplicate-agent-names PASSED"
