#!/usr/bin/env bash
#
# 29-ha-name-leases.sh — F-31 §4 (HA): fleet-wide name exclusivity via the
# shared name lease.
#
# The name-exclusivity judgment lives in the Database service (the F-23 lease
# primitives), so it spans EVERY API pod: a twin that contacts a DIFFERENT
# pod than the incumbent is refused too (the pod-local contact clock could
# not see it). The agent's INCARNATION (a persistent uuid, stored beside its
# credential file) is the lease HOLDER: a crash-restarted agent re-acquires
# ITS OWN lease instantly (CAS holder-match), while a rival incarnation is
# refused until the holder's renewals go stale.
#
# Setup: the shared stack's API (pod 1, gRPC :7105) + a SECOND API instance
# (pod 2, gRPC :7121 / HTTP :8086 / metrics :9115 — a verified-free trio) over
# the SAME database.
# Two agents share the name "ha-dupe" (group hagrp) and a COPY of the same
# credential file (the realistic cloned-image case): agent A dials pod 1,
# agent B dials pod 2.
#
# Proved here (DURABLE MEDIA FOR VERDICTS — the dedicated agents' logs are
# exception-grade reliable; the cross-pod refusal is the discriminator:
# under the pod-local guard, B WOULD have registered on pod 2):
#
#   A. CROSS-POD TWIN REFUSAL — A registers on pod 1 (holding the lease);
#      B (same name, pod 2) is REFUSED loudly ("held by a live agent
#      incarnation", naming A's holder) and keeps retrying. Undisturbed: a
#      job to the group executes under A.
#   B. FAST-RESTART INSTANCY — A is SIGKILLed; A's lease goes stale (no
#      renewals); B's retry ladder ACQUIRES the lease (takeover) and a
#      second job executes under B. (The instant same-incarnation reclaim is
#      unit-pinned: TestNameLease_FastRestartInstant.)
#
# Timing: the liveness window is 30 s (3 × the 10 s heartbeat); B's
# registration retries ramp to a 10 s cap, so the takeover wait budgets 90 s
# (worst case ≈ window + one retry + A's last-heartbeat slack).
#
# Usage: scripts/e2e/29-ha-name-leases.sh
#
# Requires: the built binaries in ./bin (run `make build` first), curl, jq.

set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

e2e_boot_stack with-agent

HA_NAME=ha-dupe
HA_GROUP=hagrp
A_LOG="$WORK/ha-a.log"
B_LOG="$WORK/ha-b.log"
API_HA_GRPC=127.0.0.1:7121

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

launch_ha_agent() { # launch_ha_agent CREDFILE LOGFILE API_GRPC_ADDR METRICS_PORT -> pid
  env CDROM_AGENT_NAME="$HA_NAME" \
      CDROM_AGENT_GROUP="$HA_GROUP" \
      CDROM_AGENT_CREDENTIAL_FILE="$1" \
      CDROM_AGENT_WORKER_BINARY="$BIN/worker" \
      CDROM_API_ADDR="$3" \
      CDROM_METRICS_ADDR=127.0.0.1:"$4" \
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
  "target_group": "$HA_GROUP",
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

# --- boot pod 2 (a SECOND API over the same database) -------------------------
# The IdP's scheme follows the harness's TLS posture (https under mTLS,
# http otherwise) — pod 2 verifies agent credentials against the SAME IdP.
IDP_SCHEME=http
[ -n "${CDROM_TLS_CA_FILE:-}" ] && IDP_SCHEME=https
e2e_start api-ha "$WORK/api-ha.log" 'serving' \
  CDROM_API_HTTP_ADDR=127.0.0.1:8086 CDROM_LISTEN_ADDR=127.0.0.1:7121 \
  CDROM_METRICS_ADDR=127.0.0.1:9115 \
  CDROM_GRPC_AUTH_ENABLED=true CDROM_GRPC_AUTH_IDP_ADDR="$IDP_SCHEME://127.0.0.1:7104" \
  CDROM_GRPC_AUTH_AUDIENCES=cdrom-api CDROM_LOG_FORMAT=text -- "$BIN/api"

# Provision: the twin holds a COPY of the incumbent's credential file.
e2e_issue_agent_credential "$HA_NAME" "$WORK/ha-a.cred" >/dev/null
cp "$WORK/ha-a.cred" "$WORK/ha-b.cred"

# === PHASE A — CROSS-POD TWIN REFUSAL =========================================
log ">> PHASE A: A registers on pod 1; B (same name, pod 2) must be refused"
A_PID=$(launch_ha_agent "$WORK/ha-a.cred" "$A_LOG" 127.0.0.1:7105 9116)
wait_pattern "$A_LOG" 'msg="agent: registered"' "A registered (pod 1)" 30
log ">> A up (pid $A_PID, pod 1)"

B_PID=$(launch_ha_agent "$WORK/ha-b.cred" "$B_LOG" "$API_HA_GRPC" 9117)
wait_pattern "$B_LOG" 'held by a live agent incarnation' "B refused CROSS-POD (the lease is shared)" 30
log ">> B REFUSED on pod 2 although A is on pod 1 (fleet-wide arbitration); B keeps retrying"

# A is UNDISTRUBED: a job to the group executes under A.
JA=$(submit_echo_job "ha-crosspod")
log ">> job id: $JA"
wait_pattern "$A_LOG" "msg=\"agent: worker launched\" job=${JA}" "A launched the job despite the cross-pod twin" 30
e2e_wait_for_status "$JA" 3 "cross-pod era job succeeded (A undisturbed)"
log ">> PHASE A PASSED (cross-pod refusal loud at boot; A's work intact)"

# === PHASE B — CRASH + CROSS-POD TAKEOVER ======================================
log ">> PHASE B: SIGKILLing A; B's retry ladder must acquire the stale lease"
T0=$(date +%s)
kill -9 "$A_PID"
wait_pattern "$B_LOG" 'msg="agent: registered"' "B took over the name (cross-pod)" 90
log ">> B registered at T+$(( $(date +%s) - T0 )) (liveness window 30 s + retry slack)"

JB=$(submit_echo_job "ha-takeover")
log ">> job id: $JB"
wait_pattern "$B_LOG" "msg=\"agent: worker launched\" job=${JB}" "B launched the job" 30
e2e_wait_for_status "$JB" 3 "takeover-era job succeeded (B owns the name)"
log ">> PHASE B PASSED (dead holder's lease yielded; B took over across pods)"

log ">> 29-ha-name-leases PASSED"
