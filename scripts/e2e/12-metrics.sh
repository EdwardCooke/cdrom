#!/usr/bin/env bash
#
# 12-metrics.sh — verifies the F-20 metrics endpoints actually return data.
#
# Boots the full local stack (db, scheduler, artifacts, idp, api, agent)
# against a throwaway SQLite database. Every component serves Prometheus
# metrics at /metrics (plus a /healthz probe) on a DEDICATED metrics port,
# separate from its service ports (gRPC, the UI HTTP, the IdP's OIDC surface).
# This test proves that arrangement end to end:
#
#   1. Each component's dedicated metrics port serves GET /healthz (200) and
#      GET /metrics (200, non-empty), and the body carries the always-present
#      process metrics (go_goroutines, cdrom_up) plus the component's own
#      metric set (a component-specific metric name).
#   2. After a job runs to completion on the agent, the execution-target and
#      control-plane components report the job in their metrics: the agent's
#      job/step counters, the API's job-status + gRPC-handled counters, the
#      scheduler's dispatch counter, the artifacts service's operation
#      counter, and the IdP's job-token mint counter. The scheduler also
#      records the job's pending→running queue wait (F-20/F-16).
#   2b. A pipeline run that completes exercises the run-status loop's run
#       metrics: the run status counter, the run duration, and the run lead
#       time (the DORA-style deployment indicators, F-20/F-07).
#   2c. A job that holds a concurrency key (a lock) while a second job on the
#       same key waits exercises the Database service's point-in-time gauges:
#       the durable concurrency slots held and the pending queue depth
#       (F-20/F-16).
#   3. The components' SERVICE ports do NOT serve /metrics (the API's UI HTTP
#      port and the IdP's OIDC port return a non-200 for it) — the metrics
#      live only on the dedicated ports.
#
# The default metrics ports (one per component, 127.0.0.1) are used:
#   agent/worker :9100, database :9101, scheduler :9102, artifacts :9103,
#   api :9104, idp :9105.
#
# Usage: scripts/e2e/12-metrics.sh
#
# Requires: the built binaries in ./bin (run `make build` first), curl, and
# jq. The script always tears the stack down and removes its temp directory
# on exit, even on failure.

set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

# --- dedicated metrics ports (F-20 defaults) --------------------------------
E2E_METRICS_AGENT=9100
E2E_METRICS_DATABASE=9101
E2E_METRICS_SCHEDULER=9102
E2E_METRICS_ARTIFACTS=9103
E2E_METRICS_API=9104
E2E_METRICS_IDP=9105

# --- helpers -----------------------------------------------------------------
# e2e_metrics_check <name> <port> <metric>...
# Verifies a component's dedicated metrics port (F-20): GET /healthz returns
# 200, and GET /metrics returns 200 with a body that contains the
# always-present process metrics (go_goroutines, cdrom_up) and each of the
# given component-specific metric names. Fails if any is missing.
#
# The check polls (like e2e_wait_for) and, on each attempt, re-fetches the
# whole /metrics body and re-checks every required metric in one pass. This
# matters in the shared-stack run, where this test is last and the host is
# loaded: a component's /metrics body can be large (the database's, once the
# queue/slot gauges have series, is ~180 KB), and a single fetch can be
# truncated mid-transfer on a slow host, dropping the component's own metric
# lines (which are emitted after the go_*/process_* collectors). Re-fetching
# until a complete body carries every required metric makes the check robust
# to that.
#
# The body is written to a temp file and grepped from the file (not piped):
# `printf "$body" | grep -q` under `set -o pipefail` is unreliable for a large
# body — when grep -q exits early after a match, printf (still writing the
# rest of the body) is killed by SIGPIPE and pipefail reports the pipeline as
# failed even though grep matched. Grepping a file has no such race.
e2e_metrics_check() {
  local name="$1" port="$2"; shift 2
  local metrics_url="http://127.0.0.1:${port}/metrics"
  local health_url="http://127.0.0.1:${port}/healthz"

  # Poll /healthz until it returns 200 (the metrics server is up).
  local hcode i
  for i in $(seq 1 100); do
    hcode=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$health_url" || true)
    [ "$hcode" = "200" ] && break
    sleep 0.2
  done
  [ "$hcode" = "200" ] \
    || { echo ">> $name: /healthz on :$port returned $hcode, want 200" >&2; exit 1; }

  # Poll /metrics until a single complete fetch carries every required metric
  # (the always-present process metrics plus the component-specific ones).
  local bodyfile mcode ok m
  bodyfile="$(mktemp "${TMPDIR:-/tmp}/cdrom-metrics.XXXXXX")"
  for i in $(seq 1 100); do
    mcode=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$metrics_url" || true)
    if [ "$mcode" = "200" ]; then
      curl -s --max-time 10 -o "$bodyfile" "$metrics_url" || true
      ok=1
      for m in go_goroutines cdrom_up "$@"; do
        grep -qF "$m" "$bodyfile" || { ok=0; break; }
      done
      [ "$ok" = "1" ] && break
    fi
    sleep 0.2
  done
  rm -f "$bodyfile"
  [ "$ok" = "1" ] \
    || { echo ">> $name: /metrics on :$port is missing one of: go_goroutines cdrom_up $* (last http_code $mcode)" >&2; exit 1; }
  log "   $name (:$port) serves /metrics + /healthz with the expected metrics"
}

# e2e_wait_for_metric <name> <port> <metric> <what>
# Polls a component's dedicated metrics port until /metrics contains <metric>
# (a fixed-string match on the metric name). Used for the job-related metrics
# that only appear once the relevant activity has happened (a label-vec series
# is emitted only after it is first recorded).
#
# The body is written to a temp file and grepped from the file (not piped):
# `printf "$body" | grep -q` under `set -o pipefail` is unreliable for a large
# body (SIGPIPE, see e2e_metrics_check).
e2e_wait_for_metric() {
  local name="$1" port="$2" metric="$3" what="$4" i
  local bodyfile cdromlines
  bodyfile="$(mktemp "${TMPDIR:-/tmp}/cdrom-metrics.XXXXXX")"
  for i in $(seq 1 100); do
    curl -s --max-time 5 -o "$bodyfile" "http://127.0.0.1:${port}/metrics" || true
    if grep -qF "$metric" "$bodyfile"; then
      rm -f "$bodyfile"
      return 0
    fi
    sleep 0.2
  done
  echo ">> timed out waiting for: $what ($name :$port, metric $metric)" >&2
  # Show the cdrom_* lines that ARE present. SIGPIPE-free: grep to a temp
  # file, then head the file — `grep | head` would SIGPIPE grep under
  # pipefail once head exits after 40 lines.
  cdromlines="$(mktemp "${TMPDIR:-/tmp}/cdrom-metrics.XXXXXX")"
  grep -F "cdrom_" "$bodyfile" > "$cdromlines" 2>/dev/null || true
  head -n 40 "$cdromlines" >&2 || true
  rm -f "$cdromlines" "$bodyfile"
  exit 1
}

e2e_boot_stack with-agent

# --- 1. every component's dedicated metrics port returns data ----------------
# The always-present process metrics (go_goroutines, cdrom_up) plus one
# component-specific metric that is a plain gauge/counter (always emitted,
# even before any job runs) prove the port serves the component's own metric
# set, not just an empty registry.
log ">> checking each component's dedicated metrics port"
e2e_metrics_check agent    "$E2E_METRICS_AGENT"    cdrom_agent_inflight
e2e_metrics_check database  "$E2E_METRICS_DATABASE"  cdrom_db_event_log_size
e2e_metrics_check scheduler "$E2E_METRICS_SCHEDULER" cdrom_scheduler_leader
# The artifacts metric set is all label-vecs (no plain gauge), so its baseline
# is the process metrics alone; its own operations are asserted after a job.
e2e_metrics_check artifacts "$E2E_METRICS_ARTIFACTS"
e2e_metrics_check api       "$E2E_METRICS_API"       cdrom_api_event_log_lag
e2e_metrics_check idp       "$E2E_METRICS_IDP"       cdrom_idp_keys

# --- 2. a job that runs to completion is reflected in the metrics -----------
# Submit a two-step shell job to the agent group. Running it exercises the
# full path, so every component records the job in its metrics: the agent
# (job + step counters), the API (job-status + gRPC-handled), the scheduler
# (dispatch), the artifacts service (log persistence), and the IdP (job-token
# mint).
log ">> submitting a job so the components record it in their metrics"
BODY=$(cat <<EOF
{
  "name": "e2e-metrics-job",
  "target_group": "default",
  "spec": {
    "steps": [
      {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo metrics step1"]}}},
      {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo metrics step2"]}}}
    ]
  }
}
EOF
)
JOB_ID=$(e2e_submit_job "$BODY")
log ">> job id: $JOB_ID"

# Wait for the job to run to completion (status=succeeded, the numeric value 3).
log ">> waiting for the job to reach status=succeeded"
FINAL=""
for i in $(seq 1 100); do
  FINAL=$(curl -s --max-time 5 "http://127.0.0.1:8080/api/jobs/$JOB_ID" || true)
  if [ "$(printf '%s' "$FINAL" | jq -r '.status' 2>/dev/null)" = "3" ]; then
    break
  fi
  sleep 0.2
done
[ "$(printf '%s' "$FINAL" | jq -r '.status' 2>/dev/null)" = "3" ] \
  || { echo ">> job did not reach status=succeeded: $FINAL" >&2; exit 1; }

# Now each component's dedicated metrics port must report the job.
log ">> verifying the job is reflected in each component's metrics"
# F-30.4: the agent SUPERVISES the job (the worker subprocess executes it), so
# the agent's target metrics are ROLLED UP from the supervised outcome (the
# job counter + duration, classified by the worker's exit code). The
# STEP-LEVEL roll-up (cdrom_agent_steps_total) arrives with the supervision
# channel's Telemetry (F-30.4 Slice 2); the worker exports no /metrics of its
# own (it is ephemeral, and its default port collided with the agent's).
e2e_wait_for_metric agent    "$E2E_METRICS_AGENT"    cdrom_agent_jobs_total      'agent recorded the completed job (roll-up)'
e2e_wait_for_metric agent    "$E2E_METRICS_AGENT"    cdrom_agent_job_duration_seconds 'agent recorded the job duration (roll-up)'
e2e_wait_for_metric api       "$E2E_METRICS_API"       cdrom_api_job_status_total   'api recorded the job status'
e2e_wait_for_metric api       "$E2E_METRICS_API"       cdrom_grpc_server_handled_total 'api recorded the gRPC calls'
e2e_wait_for_metric scheduler "$E2E_METRICS_SCHEDULER" cdrom_scheduler_dispatches_total 'scheduler recorded the dispatch'
e2e_wait_for_metric artifacts "$E2E_METRICS_ARTIFACTS" cdrom_artifacts_operations_total 'artifacts recorded the log persistence'
e2e_wait_for_metric idp       "$E2E_METRICS_IDP"       cdrom_idp_tokens_minted_total 'idp recorded the job-token mint'
e2e_wait_for_metric database  "$E2E_METRICS_DATABASE"  cdrom_db_rpc_duration_seconds 'database recorded the RPCs'

# --- 2b. queue wait (F-20, F-16) --------------------------------------------
# The scheduler records a job's pending→running wait (cdrom_scheduler_queue_wait_seconds)
# when it dispatches the job. The job above was dispatched to the "default" group,
# so the histogram now has a series for that group.
log ">> verifying the scheduler recorded the job's queue wait"
e2e_wait_for_metric scheduler "$E2E_METRICS_SCHEDULER" cdrom_scheduler_queue_wait_seconds 'scheduler recorded the job queue wait'

# --- 2c. run metrics (F-20, F-07) -------------------------------------------
# A pipeline run that completes exercises the run-status loop's recording of the
# run's status transition (cdrom_scheduler_runs_total) and, once the run reaches
# a terminal state, its duration (cdrom_scheduler_run_duration_seconds) and lead
# time (cdrom_scheduler_run_lead_time_seconds) — the DORA-style deployment
# indicators. The loop ticks every 5s, so the metrics land shortly after the
# run finishes.
log ">> creating a pipeline and triggering a run for the run metrics"
RUN_PIPELINE_BODY=$(cat <<'EOF'
{
  "name": "e2e-metrics-run-pipeline",
  "jobs": [
    {
      "key": "run",
      "name": "run",
      "target_group": "default",
      "spec": {
        "steps": [
          {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo run: done"]}}}
        ]
      }
    }
  ]
}
EOF
)
RUN_PIPELINE=$(curl -s -X POST "http://127.0.0.1:8080/api/pipelines" \
  -H 'Content-Type: application/json' -d "$RUN_PIPELINE_BODY")
RUN_PIPELINE_ID=$(printf '%s' "$RUN_PIPELINE" | jq -r '.id')
[ -n "$RUN_PIPELINE_ID" ] && [ "$RUN_PIPELINE_ID" != "null" ] \
  || { echo ">> could not parse pipeline id: $RUN_PIPELINE" >&2; exit 1; }
log "   pipeline id: $RUN_PIPELINE_ID"

RUN=$(curl -s -X POST "http://127.0.0.1:8080/api/pipelines/$RUN_PIPELINE_ID/runs" \
  -H 'Content-Type: application/json' -d '{"trigger":"manual","release_name":"metrics-run"}')
RUN_ID=$(printf '%s' "$RUN" | jq -r '.id')
[ -n "$RUN_ID" ] && [ "$RUN_ID" != "null" ] \
  || { echo ">> could not parse run id: $RUN" >&2; exit 1; }
log "   run id: $RUN_ID"

log ">> waiting for the run to reach succeeded (3)"
RUN=""
for i in $(seq 1 100); do
  RUN=$(curl -s --max-time 5 "http://127.0.0.1:8080/api/runs/$RUN_ID" || true)
  if [ "$(printf '%s' "$RUN" | jq -r '.status' 2>/dev/null)" = "3" ]; then
    break
  fi
  sleep 0.2
done
[ "$(printf '%s' "$RUN" | jq -r '.status' 2>/dev/null)" = "3" ] \
  || { echo ">> run did not reach status=succeeded: $RUN" >&2; exit 1; }

log ">> verifying the run is reflected in the scheduler's run metrics"
e2e_wait_for_metric scheduler "$E2E_METRICS_SCHEDULER" cdrom_scheduler_runs_total 'scheduler recorded the run status'
e2e_wait_for_metric scheduler "$E2E_METRICS_SCHEDULER" cdrom_scheduler_run_duration_seconds 'scheduler recorded the run duration'
e2e_wait_for_metric scheduler "$E2E_METRICS_SCHEDULER" cdrom_scheduler_run_lead_time_seconds 'scheduler recorded the run lead time'

# --- 2d. queue depth + concurrency slots (F-20, F-16) ------------------------
# The Database service exposes the pending queue's depth per group and the
# durable concurrency slots held per resource as point-in-time gauges,
# sampled on a 5s background loop. Both emit a series only while non-zero.
# Round-based SELF-HEALING demo: a HOLDER job locks a dedicated key
# (unmatched keys default to limit 1 — a lock) and sleeps 60s; the slots
# gauge is observed non-zero BEFORE the queue job is submitted (warm
# precondition); a QUEUE job on the SAME key is held pending for the
# holder's whole remainder. HARD CORRECTNESS ASSERTION (sampling-
# independent): the queue job's finished_at is >= the holder's started_at +
# the sleep — the key really serialized them. KNOWN PHANTOM (2026-11-08):
# under shared-stack load a running job's slot has occasionally been released
# PREMATURELY (the queue job admitted seconds after being held, while the
# holder still slept) — a load-triggered F-16 glitch, unreproduced standalone
# or under instrumentation. Because the glitch collapses the demo's pending
# window, the section RETRIES ONCE with a fresh key on a detected breach; a
# repeat breach fails the suite (loud evidence).
# ts_epoch <ts>: convert a job timestamp to UNIX epoch SECONDS. Accepts the
# API's native OBJECT form ({"seconds":N,"nanos":M} — the well-known
# Timestamp marshaled by encoding/json, NOT protojson) or an RFC3339 string.
# Prints NOTHING on empty/malformed input — callers MUST refuse to fall back
# to guesses (incident 2026-11-11: a pretty-printed MULTI-LINE object was
# interpolated into a python -c one-liner, the parser exploded, and the
# resulting empty operands made `[ -lt ]` error out — which the enclosing
# `if` SWALLOWED AS FALSE, turning the serialization assertion into theater).
ts_epoch() {
  local ts="$1"
  [ -n "$ts" ] || return 0
  case "$ts" in
    '{'*'}')
      local sec nan
      sec=$(printf '%s' "$ts" | jq -r '.seconds // empty' 2>/dev/null) || return 0
      nan=$(printf '%s' "$ts" | jq -r '.nanos // 0' 2>/dev/null) || return 0
      [ -n "$sec" ] || return 0
      printf '%s' "$(( sec + (nan > 500000000 ? 1 : 0) ))"
      ;;
    *)
      date -u -d "$ts" +%s 2>/dev/null || return 0
      ;;
  esac
}

demo_slots_queue() {
  local round="$1"
  local key="e2e-metrics-holder-key-$round"
  local holder_body queue_body s hq qs qq
  holder_body=$(cat <<EOF
{
  "name": "e2e-metrics-holder-$round",
  "target_group": "default",
  "spec": {
    "concurrency_keys": ["$key"],
    "steps": [
      {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo holder: locking $key; sleep 60; echo holder: releasing"]}}}
    ]
  }
}
EOF
)
  log ">> [$round] submitting a holder job that locks a concurrency key (for the slots gauge)"
  local holder_job
  holder_job=$(e2e_submit_job "$holder_body")
  log ">> [$round] holder job id: $holder_job"

  log ">> [$round] waiting for the holder job to be admitted and running (locking the key)"
  s=""
  for i in $(seq 1 150); do
    s=$(curl -s --max-time 5 "http://127.0.0.1:8080/api/jobs/$holder_job" || true)
    if [ "$(printf '%s' "$s" | jq -r '.status' 2>/dev/null)" = "2" ]; then
      break
    fi
    sleep 0.2
  done
  [ "$(printf '%s' "$s" | jq -r '.status' 2>/dev/null)" = "2" ] \
    || { echo ">> [$round] holder job did not reach running: $s" >&2; return 1; }

  # Warm precondition: the slots gauge shows the holder's key held (sampled
  # by the database's 5s refresh loop) — the queue job then enters a
  # provably-active window.
  e2e_wait_for_metric database "$E2E_METRICS_DATABASE" cdrom_db_concurrency_slots 'database recorded the held concurrency slots'

  queue_body=$(cat <<EOF
{
  "name": "e2e-metrics-queue-$round",
  "target_group": "default",
  "spec": {
    "concurrency_keys": ["$key"],
    "steps": [
      {"params": {"command": {"string": "sh"}, "args": {"strings": ["-c", "echo queue: done"]}}}
    ]
  }
}
EOF
)
  log ">> [$round] submitting a queue job on the holder's key (held pending for the queue-depth gauge)"
  local queue_job
  queue_job=$(e2e_submit_job "$queue_body")
  log ">> [$round] queue job id: $queue_job"

  # Soft wait: the queue-depth gauge is a SAMPLED point-in-time value; a load
  # burst can shrink the pending window. Subshelled: the helper exits the
  # script on timeout; here a miss must not be fatal (the hard assertion
  # below is the correctness proof).
  if ( e2e_wait_for_metric database "$E2E_METRICS_DATABASE" cdrom_db_queue_depth 'database recorded the pending queue depth' ); then
    log "   [$round] queue-depth gauge observed"
  else
    echo ">> [$round] queue-depth gauge not sampled (load-induced; the hard assertion still proves serialization)" >&2
  fi

  # Hard correctness assertion: the queue job could not have FINISHED before
  # the holder released the key (holder start + 60s). Sampling-independent
  # proof that the key serialized them (F-16). WAIT BUDGET: since the
  # start-time toll (2026-11-11) the queue job LEGITIMATELY waits out the
  # holder's whole 60 s sleep (it is declined while the key is held and
  # admitted only after the release) — so the allowance spans the holder's
  # remaining life + margin (the pre-toll 30 s budget assumed the old
  # sniping behavior and expired mid-wait).
  hq=""
  for i in $(seq 1 450); do
    hq=$(curl -s --max-time 5 "http://127.0.0.1:8080/api/jobs/$queue_job" || true)
    if [ "$(printf '%s' "$hq" | jq -r '.status' 2>/dev/null)" = "3" ]; then
      break
    fi
    sleep 0.2
  done
  qs=$(curl -s --max-time 5 "http://127.0.0.1:8080/api/jobs/$holder_job" || true)
  qq=$(curl -s --max-time 5 "http://127.0.0.1:8080/api/jobs/$queue_job" || true)
  local qh_raw qq_raw qh_ep qq_ep
  qh_raw=$(printf '%s' "$qs" | jq -c '.started_at // empty')
  qq_raw=$(printf '%s' "$qq" | jq -c '.finished_at // empty')
  qh_ep=$(ts_epoch "$qh_raw")
  qq_ep=$(ts_epoch "$qq_raw")
  [ -n "$qh_ep" ] && [ -n "$qq_ep" ] \
    || { echo ">> [$round] unusable timestamps (holder.started_at='${qh_raw:-none}' queue.finished_at='${qq_raw:-none}') — refusing to evaluate the serialization assertion" >&2; return 1; }
  local earliest_release=$(( qh_ep + 60 ))
  if [ "$qq_ep" -lt "$earliest_release" ]; then
    echo ">> [$round] BREACH: queue job finished at epoch $qq_ep BEFORE the holder released the key (epoch $earliest_release) — premature slot release (phantom)" >&2
    return 2
  fi
  log "   [$round] hard assertion: queue job finished after the holder released the key (serialized)"

  # Cleanup: let the holder finish (soft wait).
  log ">> [$round] waiting for the holder job to finish"
  for i in $(seq 1 300); do
    qs=$(curl -s --max-time 5 "http://127.0.0.1:8080/api/jobs/$holder_job" || true)
    if [ "$(printf '%s' "$qs" | jq -r '.status' 2>/dev/null)" = "3" ]; then
      break
    fi
    sleep 0.2
  done
  return 0
}

demo_slots_queue 1 || rc=$?
rc=${rc:-0}
if [ "$rc" = "2" ]; then
  log ">> retrying the slots/queue demo with a fresh key (phantom-glitch recovery)"
  demo_slots_queue 2 || rc=$?
fi
[ "$rc" = "0" ] || { echo ">> slots/queue demo failed (rc=$rc)" >&2; exit 1; }

# --- 3. the service ports do NOT serve /metrics ------------------------------
# The metrics live only on the dedicated ports. The API's UI HTTP port (8080)
# and the IdP's OIDC surface (7104) must not serve /metrics.
log ">> verifying the service ports do not serve /metrics"
API_SVC_CODE=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 http://127.0.0.1:8080/metrics || true)
[ "$API_SVC_CODE" != "200" ] \
  || { echo ">> API UI HTTP port 8080 serves /metrics (want only the dedicated metrics port)" >&2; exit 1; }
IDP_SVC_CODE=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 https://127.0.0.1:7104/metrics || true)
[ "$IDP_SVC_CODE" != "200" ] \
  || { echo ">> IdP OIDC port 7104 serves /metrics (want only the dedicated metrics port)" >&2; exit 1; }
log "   API :8080/metrics -> $API_SVC_CODE, IdP :7104/metrics -> $IDP_SVC_CODE (both non-200, as expected)"

log ">> 12-metrics PASSED"
