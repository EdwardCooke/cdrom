import React, {useCallback, useEffect, useRef, useState} from 'react';
import {Banner, Button, Textarea, TextInput} from '@primer/react';
import {ArrowLeftIcon, CheckIcon, PencilIcon, PlayIcon, XIcon} from '@primer/octicons-react';

// The run detail page: ONE pipeline run's jobs, with the actions that matter
// while a run is in flight — approving/rejecting an F-13 approval gate (the
// job resumes or fails on the decision), cancelling, and re-running finished
// jobs. Reached by clicking a run on the pipeline's runs tab
// (/pipelines/<id>/runs/<runId>).
//
// Data: the run (GET /api/pipelines/{id}/runs, filtered client-side — the
// list endpoint has no single-run sibling the UI needs), the run's jobs
// (GET /api/jobs?pipeline_id=..., filtered by run_id), and each job's log
// files (GET /api/jobs/{id}/logs, fetched lazily per expanded job). Actions:
// POST /api/jobs/{id}/approve | /reject (optional {reason}), /cancel, /rerun.
//
// LIVENESS: the shared event bus (GET /api/ws) pushes job_status / run_status
// events; any event touching THIS run bumps a debounce timer that re-fetches
// the run + its jobs, so gates appearing/resolving and statuses advancing
// show up without a manual refresh. The socket is opportunistic: if it fails,
// the page still works (manual Refresh).

// The run status enum (mirrors the API's RunStatus; the API marshals the proto
// enum as its NUMBER). Kept in sync with index.jsx's copy. 6 is the
// WAITING_GATE state (F-13/F-17/F-13.1): every in-flight job is paused at a
// gate — the run waits on a DECISION, not on compute. The label stays SHORT
// (fits the heading on one line); the chip's title spells the state out.
const RUN_STATUS_LABELS = {
  1: 'pending',
  2: 'running',
  3: 'succeeded',
  4: 'failed',
  5: 'cancelled',
  6: 'gated',
};

// The tooltip for the gated run chip (the short label alone never carries
// the meaning — the title spells it out for hover AND screen readers).
const RUN_STATUS_TITLES = {
  6: 'Gated — every in-flight job is paused at a gate (approval / manual proceed); the run waits on a decision.',
};

// The job status enum (mirrors the API's JobStatus), with the chip tone used
// for each state. 8/9 are the NON-TERMINAL gate states (F-13/F-17): they keep
// the run "running" and are the ones this page exists to act on. 10 is the
// F-13.1 PARKED state: the job's worker EVAPORATED at an approval gate (the
// execution is checkpointed, no process resident) — the gate is still
// decisive here (approve/reject), and the gate's AGE is surfaced (the
// timeout clock is frozen while parked).
const JOB_STATUS_META = {
  1: {label: 'pending', tone: 'muted'},
  2: {label: 'running', tone: 'accent'},
  3: {label: 'succeeded', tone: 'success'},
  4: {label: 'failed', tone: 'danger'},
  5: {label: 'cancelled', tone: 'muted'},
  6: {label: 'timed out', tone: 'danger'},
  7: {label: 'skipped', tone: 'muted'},
  8: {label: 'awaiting approval', tone: 'gate'},
  9: {label: 'awaiting proceed', tone: 'gate'},
  10: {label: 'parked at gate', tone: 'gate'},
};

// Format a protobuf Timestamp ({seconds, nanos}) for display; '—' when absent.
function formatTimestamp(timestamp) {
  if (!timestamp) return '—';
  const seconds = timestamp.seconds !== undefined ? timestamp.seconds
    : timestamp.Seconds !== undefined ? timestamp.Seconds : undefined;
  if (seconds === undefined) {
    const parsed = new Date(timestamp);
    return Number.isNaN(parsed.getTime()) ? '—' : parsed.toLocaleString();
  }
  return new Date(seconds * 1000).toLocaleString();
}

// Compact form of an epoch-ms instant for dense exhibit text (the Attempt
// picker's option labels): the CLOCK TIME for an attempt that started today,
// date + time for an older one (attempts routinely span midnight). Empty
// when the instant is unknown, so callers fall back to a bare label.
function formatAttemptStart(epochMillis) {
  if (!Number.isFinite(epochMillis)) return '';
  const when = new Date(epochMillis);
  return when.toDateString() === new Date().toDateString()
    ? when.toLocaleTimeString()
    : `${when.toLocaleDateString()}, ${when.toLocaleTimeString()}`;
}

// Humanize a duration in millis as a coarse age ("3h", "5d", "42m", "just
// now"). Used for the gate's AGE (F-13.1): a reviewer sees staleness without
// the timeout clock punishing it (the clock freezes while parked).
function formatAge(milliseconds) {
  if (!(milliseconds > 0)) return 'just now';
  const seconds = Math.floor(milliseconds / 1000);
  if (seconds < 60) return `${seconds}s`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return `${hours}h`;
  return `${Math.floor(hours / 24)}d`;
}

// Extract a protobuf Timestamp's epoch millis from either JSON casing
// ({seconds}/{Seconds}); NaN when absent.
function timestampMillis(timestamp) {
  if (!timestamp) return Number.NaN;
  const seconds = timestamp.seconds !== undefined ? timestamp.seconds
    : timestamp.Seconds !== undefined ? timestamp.Seconds : undefined;
  if (typeof seconds !== 'number') return Number.NaN;
  return seconds * 1000;
}

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

// One job row: status chip, timing, expandable log pane, and the action
// buttons appropriate to its state.
// Archived log-record names carry a "#<gen>" suffix (F-04 log history): a
// re-run or automatic retry seals the outgoing attempt's records and frees
// the canonical names for the fresh attempt. Fan-out jobs additionally
// persist each agent's output under AGENT-SCOPED names (F-02 log
// separation): the combined log "job.log.<agent>" and per-step
// "<step>.<agent>.log". Parsing BOTH dimensions lets the log pane offer an
// Attempt picker AND an Agent picker; generation 0 is the CURRENT attempt,
// and an empty agent is the job-level (blended) log.
function logBaseName(name) {
  const idx = name.lastIndexOf('#');
  if (idx <= 0 || idx === name.length - 1) return {stem: name, gen: 0};
  const gen = Number.parseInt(name.slice(idx + 1), 10);
  if (!Number.isInteger(gen) || gen < 0) return {stem: name, gen: 0};
  return {stem: name.slice(0, idx), gen};
}

// splitLogName decomposes a log record's name into its dimensions: the
// attempt generation ("#N" suffix, F-04), the producing agent (the trailing
// ".<segment>" of a combined log, F-02 log separation; '' = job-level),
// whether the record is a COMBINED log (vs a per-step log), and the STEM
// (the name minus the generation suffix — what the file tabs display).
//
// Shapes (mirror the API's agentScopedLogNames): a COMBINED log is
// "job.log" or "job.log.<agent>" (the ".log" is EMBEDDED, not trailing);
// a PER-STEP log is "<step>.log" or "<step>.<agent>.log" (trailing ".log",
// agent segment before it). Discriminate on the embedded/trailing ".log".
const COMBINED_BASE = 'job.log'; // mirrors the API's jobLogName constant

function splitLogName(name) {
  const {stem, gen} = logBaseName(name);
  if (stem === COMBINED_BASE) return {gen, agent: '', combined: true, stem};
  if (stem.startsWith(COMBINED_BASE + '.')) {
    return {gen, agent: stem.slice(COMBINED_BASE.length + 1), combined: true, stem};
  }
  if (stem.endsWith('.log')) {
    // Per-step: "<step>[.<agent>].log". Strip the ".log", then peel a
    // trailing agent segment if more than one dot remains.
    const body = stem.slice(0, -4);
    const dot = body.lastIndexOf('.');
    if (dot > 0) return {gen, agent: body.slice(dot + 1), combined: false, stem};
    return {gen, agent: '', combined: false, stem};
  }
  return {gen, agent: '', combined: false, stem};
}

// normalizeAgent picks the agent the pane should show: the user's preference
// when the listing still offers it, else the job-level ('') view when the
// listing has one, else the alphabetically first agent (a fan-out job's
// records are ALL agent-scoped — there may be no blended view at all, and a
// select whose value matches no option renders blank).
function normalizeAgent(agents, preferred) {
  if (agents.includes(preferred)) return preferred;
  if (agents.includes('')) return '';
  return [...agents].sort()[0] || '';
}

// pickPreferredLog chooses the file the pane shows for a (generation, agent)
// pair from the job's log listing: the pair's COMBINED log when present,
// else the pair's first record; when the pair is empty, the generation's
// combined log, else its first record; null when the generation has no
// records at all. Candidate filtering ALWAYS runs over the FULL listing —
// deriving candidates from a subset filtered by a DIFFERENT dimension (the
// stale-closure trap: genFiles is filtered by the OLD generation, so
// intersecting it with the NEW one is provably empty) yields an empty pool
// and blanks the pane with "(no output ...)".
function pickPreferredLog(files, gen, agent) {
  const pair = files.filter(f => {
    const dims = splitLogName(f.name);
    return dims.gen === gen && dims.agent === agent;
  });
  const genOnly = files.filter(f => splitLogName(f.name).gen === gen);
  const candidates = pair.length > 0 ? pair : genOnly;
  return candidates.find(f => splitLogName(f.name).combined)
    || candidates.find(f => f.name === 'job.log')
    || candidates[0]
    || null;
}

function RunJobRow({job, onChanged}) {
  const jobId = field(job, 'id', 'Id');
  const jobStatus = field(job, 'status', 'Status');
  const meta = JOB_STATUS_META[jobStatus] || {label: String(jobStatus ?? ''), tone: 'muted'};
  const [expanded, setExpanded] = useState(false);
  const [logs, setLogs] = useState(null);       // null = not fetched yet
  const [logBody, setLogBody] = useState('');
  const [logName, setLogName] = useState('');
  // Which attempt GENERATION the log pane displays (F-04 log history): 0 =
  // the current attempt (canonical names), N>0 = archived records "#N".
  const [logGen, setLogGen] = useState(0);
  // Which AGENT's logs the pane displays (F-02 log separation): '' = the
  // job-level (blended) log, otherwise an agent-scoped record's agent.
  const [logAgent, setLogAgent] = useState('');
  // The user's EXPLICIT picker intents, distinct from what the pane ENDS UP
  // showing: a re-run archives the current attempt, so a refetch may SNAP
  // the view somewhere else (e.g. the newest archived generation, when gen 0
  // has no records yet). Recording the intent separately lets the refetch
  // honour the pick when the listing offers it again — and snap BACK to
  // "Current" once the incoming attempt's logs land — instead of mistaking
  // a forced snap for a deliberate choice.
  const userGenIntent = useRef(0);
  const userAgentIntent = useRef('');
  const [acting, setActing] = useState('');     // which action is in flight
  const [actionError, setActionError] = useState('');
  const [reason, setReason] = useState('');
  const [showReason, setShowReason] = useState(false);
  // Monotonic guard for OUT-OF-ORDER body fetches: a re-run/refetch storm can
  // overlap several log fetches; only the LATEST request may write the pane,
  // so a slow stale response can never overwrite (blank out) fresh content.
  const bodySeq = useRef(0);

  const awaitingApproval = jobStatus === 8;
  const awaitingProceed = jobStatus === 9;
  // PARKED (F-13.1): the worker evaporated at the gate — the gate is still
  // decisive (approve/reject), and the row wears the gated treatment.
  const parked = jobStatus === 10;
  const finished = [3, 4, 5, 6, 7].includes(jobStatus);
  // The gate's AGE (F-13.1): from the job's gate-entry time to now (or to
  // the decision time once resolved). Recomputed on each render — the page
  // re-fetches on every job_status event, so the age stays honest.
  const gateEnteredAt = timestampMillis(field(job, 'approval_requested_at', 'ApprovalRequestedAt'));
  const gateDecidedAt = timestampMillis(field(job, 'approval_decided_at', 'ApprovalDecidedAt'));
  const gateAge = Number.isFinite(gateEnteredAt)
    ? formatAge((Number.isFinite(gateDecidedAt) ? gateDecidedAt : Date.now()) - gateEnteredAt)
    : '';

  // Load the job's logs on demand (expand): list the log files, then fetch the
  // selected generation's combined log. Guards:
  //   - a LOADED flag stops repeats once the file list is in hand;
  //   - a MOUNTED flag stops setState after unmount (collapse / navigate);
  //   - NO abort-on-clean: StrictMode's simulated remount runs the cleanup
  //     between the two simulated mounts, and an abort there would kill the
  //     very fetch the second mount started — the pane would stay blank. The
  //     fetches are cheap and idempotent, so overlapping them is harmless.
  // REFETCH ON CHANGE: a re-run/retry archives the outgoing attempt's logs
  // (F-04 log history), changing the listing — so the effect ALSO re-runs
  // when the job's attempt/status signature changes while expanded, resetting
  // the latch and reloading (without this, a pane opened before a re-run
  // would keep showing the stale, pre-rerun listing with no Attempt picker).
  //
  // SELF-HEALING: the listing is the SOURCE OF TRUTH for which generations and
  // agents exist. Every load re-resolves logGen/logAgent against the FRESH
  // listing (never trusting a stale pick blindly), and the resolved picks are
  // guaranteed to be options the <select> actually renders — so the pane can
  // never strand on a generation/agent that the listing no longer offers (the
  // "Attempt dropdown stops growing / dev-agent won't select" freeze). The
  // job signature (attempt:status) is the refetch TRIGGER; the listing fetch
  // is the arbiter of what to SHOW.
  const logsLoaded = useRef(false);
  // The refetch TRIGGER. attempt:status ALONE is insufficient: a manual re-run
  // resets attempt to 1 and cycles status 3→1→2→3, ENDING on the SAME
  // signature it started from — so the final transition (whose listing now
  // carries the freshly-sealed "#N") is indistinguishable from the initial
  // load and the pane keeps the STALE, shorter listing (the "Attempt dropdown
  // stops growing" freeze). Folding in finished_at makes EVERY completion a
  // distinct signature: a re-run's terminal transition lands on a NEW
  // finished_at (microsecond precision), forcing the reload that grows the
  // Attempt picker. (The Job proto carries no updated_at, so it is excluded.)
  const finishedAt = timestampMillis(field(job, 'finished_at', 'FinishedAt'));
  const jobSignature = `${field(job, 'attempt', 'Attempt')}:${jobStatus}:${finishedAt}`;
  const prevSignature = useRef(jobSignature);
  useEffect(() => {
    if (prevSignature.current !== jobSignature) {
      prevSignature.current = jobSignature;
      logsLoaded.current = false; // the listing changed underneath us
    }
  }, [jobSignature]);
  // Fetch one log file's body into the pane. The seq guard discards STALE
  // responses: a re-run/refetch storm overlaps several fetches, and only
  // the LATEST request may write — a slow loser can never blank fresh
  // content. A failed fetch is distinguished from an empty file.
  const loadLogFile = useCallback((name) => {
    const seq = ++bodySeq.current;
    setLogName(name);
    fetch(`/api/jobs/${jobId}/logs/${encodeURIComponent(name)}`)
      .then(response => (response.ok ? response.text() : null))
      .then(text => {
        if (seq !== bodySeq.current) return;
        setLogBody(text === null ? '(unable to load)' : (text || '(empty)'));
      });
  }, [jobId]);
  useEffect(() => {
    if (!expanded || logsLoaded.current) return undefined;
    logsLoaded.current = true;
    let mounted = true;
    let retryTimer = null;
    // One listing pass: fetch the file list, resolve the picks, fetch the
    // chosen body. Invoked AGAIN (bounded, once) when the CURRENT attempt
    // has no records yet — a re-run archives them moments before the
    // incoming attempt's logs land, and a fast job can finish before the
    // records become visible, so the status-event-driven refetch races the
    // log finalization. The delayed retry catches "Current" when the records
    // arrive, with no manual refresh.
    const loadOnce = () => {
      const seq = ++bodySeq.current;
      fetch(`/api/jobs/${jobId}/logs`)
      .then(response => (response.ok ? response.json() : []))
      .then(list => {
        if (!mounted) return;
        const files = Array.isArray(list) ? list : [];
        setLogs(files);
        // Generation resolution, in priority order:
        //   1. the USER'S INTENT when the fresh listing still offers it
        //      (studying "Previous (#1)" across a re-run keeps it);
        //   2. the CURRENT attempt (gen 0) — INCLUDING when the pane was
        //      snapped elsewhere by an EARLIER refetch: the incoming
        //      attempt's logs arriving restores "Current" automatically,
        //      so the user never stares at an archived generation while
        //      the new run's output lands;
        //   3. when gen 0 has NO records yet (a re-run JUST archived the
        //      outgoing attempt and the incoming one has not logged), the
        //      NEWEST archived generation — the logs must not disappear
        //      under the user.
        const gens = [...new Set(files.map(f => logBaseName(f.name).gen))];
        // Resolve the generation to DISPLAY. Priority:
        //   1. the user's intent IF the fresh listing still offers it;
        //   2. the CURRENT attempt (gen 0) — restoring "Current" the moment
        //      the incoming attempt's logs land;
        //   3. the NEWEST archived generation when gen 0 has no records yet
        //      (a re-run JUST archived the outgoing attempt and the incoming
        //      one has not logged) — the logs must not disappear.
        // CRITICAL: effGen is ALWAYS a generation the listing actually
        // contains (falls back to the newest, or 0 for an empty listing), so
        // the Attempt <select> never binds to a missing option (which React
        // renders as value="" / NaN and BLANKS the pane).
        const effGen = gens.includes(userGenIntent.current) ? userGenIntent.current
          : gens.includes(0) ? 0
            : (gens.length > 0 ? Math.max(...gens) : 0);
        setLogGen(effGen);
        // Resolve the agent to DISPLAY within effGen. The agent universe is
        // effGen's OWN records (normalizing across ALL generations could pick
        // an agent with no records in effGen — an empty pane). effAgent is
        // ALWAYS an agent effGen offers (or '' when effGen has none), so the
        // Agent <select> never strands on a missing option either.
        const agentsInEffGen = [...new Set(
          files.filter(f => splitLogName(f.name).gen === effGen)
            .map(f => splitLogName(f.name).agent))];
        const effAgent = agentsInEffGen.length > 0
          ? normalizeAgent(agentsInEffGen, userAgentIntent.current)
          : '';
        setLogAgent(effAgent);
        // Show that generation's + agent's COMBINED log when present (else
        // the generation's first listed file). Candidates are drawn from
        // the FULL listing — never from a subset pre-filtered by a stale
        // dimension.
        const preferred = pickPreferredLog(files, effGen, effAgent);
        if (!preferred) {
          setLogBody('No output.');
          return null;
        }
        setLogName(preferred.name);
        return fetch(`/api/jobs/${jobId}/logs/${encodeURIComponent(preferred.name)}`)
          .then(response => (response.ok ? response.text() : ''));
      })
      .then(text => {
        // The seq guard: a newer fetch (a file-tab click, a later refetch)
        // owns the pane — discard this stale response.
        if (seq !== bodySeq.current) return;
        if (mounted && text !== null && text !== undefined) setLogBody(text || 'No output.');
      })
      .catch(() => {
        // Surface the failure AND reset the latch so a later expand retries.
        logsLoaded.current = false;
        if (mounted && seq === bodySeq.current) setLogBody('Unable to load logs.');
      });
    };
    loadOnce();
    // BOUNDED RETRY: when the CURRENT attempt has no records yet (the
    // re-run raced the log finalization), re-check twice (~1 s apart) so
    // "Current" appears the moment the incoming attempt's logs land. The
    // retry is capped so a job that legitimately produces no output does
    // not spin forever.
    retryTimer = setTimeout(function retry(pass) {
      if (!mounted) return;
      fetch(`/api/jobs/${jobId}/logs`)
        .then(response => (response.ok ? response.json() : []))
        .then(list => {
          if (!mounted) return;
          const files = Array.isArray(list) ? list : [];
          const hasCurrent = files.some(f => logBaseName(f.name).gen === 0);
          if (hasCurrent || pass >= 2) return;
          loadOnce();
          retryTimer = setTimeout(() => retry(pass + 1), 1000);
        })
        .catch(() => {});
    }, 1000);
    return () => {
      mounted = false;
      clearTimeout(retryTimer);
    };
  }, [expanded, jobId, jobSignature]);

  // BODY SYNC: the pickers bind to safeGen/safeAgent (clamped to the listing),
  // but the BODY is fetched imperatively — so when the listing changes
  // underneath a drifted pick (a re-run archives the generation the pane was
  // showing), the clamped picker moves while the body would stay stale. This
  // effect heals the DRIFT: when the STORED logGen is no longer offered by the
  // listing, snap it (and the agent) to what the listing DOES offer and load
  // that body, so the picker and the pane never disagree. The guard compares
  // against the STORED pick (not the intent ref), so a deliberate pick the
  // listing still offers is left untouched, and snapping converges in one hop
  // (no loop: after setLogGen the stored pick equals the offered one).
  useEffect(() => {
    if (!expanded || logs === null) return;
    if (logs.some(f => logBaseName(f.name).gen === logGen)) return; // still offered
    const gens = [...new Set(logs.map(f => logBaseName(f.name).gen))];
    const healedGen = gens.includes(0) ? 0 : (gens.length > 0 ? Math.max(...gens) : 0);
    setLogGen(healedGen);
    const agentsInHealed = [...new Set(
      logs.filter(f => splitLogName(f.name).gen === healedGen)
        .map(f => splitLogName(f.name).agent))];
    const healedAgent = agentsInHealed.length > 0
      ? normalizeAgent(agentsInHealed, userAgentIntent.current) : '';
    userAgentIntent.current = healedAgent;
    setLogAgent(healedAgent);
    const preferred = pickPreferredLog(logs, healedGen, healedAgent);
    if (preferred) loadLogFile(preferred.name);
  }, [logs, logGen, expanded, loadLogFile]);

  const act = useCallback(async (path, body) => {
    setActing(path);
    setActionError('');
    try {
      const response = await fetch(`/api/jobs/${jobId}/${path}`, {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body || {}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setReason('');
      setShowReason(false);
      onChanged();
    } catch (cause) {
      setActionError(cause.message);
    } finally {
      setActing('');
    }
  }, [jobId, onChanged]);

  return (
    <div className={`run-job-row${awaitingApproval || awaitingProceed || parked ? ' run-job-gated' : ''}`}>
      <div className="run-job-main">
        <div className="run-job-title">
          <strong>{field(job, 'name', 'Name')}</strong>
          <span className={`kind-chip job-status-${meta.tone}`}>{meta.label}</span>
          {field(job, 'environment', 'Environment') && (
            <span className="role-chip">{field(job, 'environment', 'Environment')}</span>
          )}
          <button
            type="button"
            className="run-job-expand"
            aria-expanded={expanded}
            onClick={() => setExpanded(value => !value)}
          >
            {expanded ? 'Hide logs' : 'Logs'}
          </button>
        </div>
        <div className="run-job-meta">
          <span>attempt {field(job, 'attempt', 'Attempt') || 1}{field(job, 'max_attempts', 'MaxAttempts') ? ` of ${field(job, 'max_attempts', 'MaxAttempts')}` : ''}</span>
          <span>created {formatTimestamp(field(job, 'created_at', 'CreatedAt'))}</span>
          {field(job, 'started_at', 'StartedAt') && <span>started {formatTimestamp(field(job, 'started_at', 'StartedAt'))}</span>}
          {field(job, 'finished_at', 'FinishedAt') && <span>finished {formatTimestamp(field(job, 'finished_at', 'FinishedAt'))}</span>}
        </div>
        {jobStatus === 1 && (field(job, 'depends_on', 'DependsOn') || []).length > 0 && (
          <div className="run-job-note-block">Waiting for its dependencies to finish — it starts automatically once they do.</div>
        )}
        {(awaitingApproval || parked) && field(job, 'approval_message', 'ApprovalMessage') && (
          <div className="run-job-message">{field(job, 'approval_message', 'ApprovalMessage')}</div>
        )}
        {/* The gate's AGE (F-13.1): staleness visible without the timeout
            clock punishing it — the clock freezes while a job is parked. */}
        {(awaitingApproval || parked) && gateAge && (
          <div className="run-job-note-block">
            {parked
              ? `Parked at the gate ${gateAge} ago — the worker detached; approving spawns a resume worker.`
              : `Waiting at the gate for ${gateAge}.`}
          </div>
        )}
        {actionError && <Banner variant="critical" title={actionError} onDismiss={() => setActionError('')}/>}
        {showReason && (
          <Textarea
            aria-label="Decision reason"
            value={reason}
            onChange={event => setReason(event.target.value)}
            placeholder="Optional reason…"
            rows={2}
          />
        )}
      </div>
      <div className="run-job-actions">
        {(awaitingApproval || parked) && (
          <>
            {!showReason && (
              <Button size="small" variant="outline" onClick={() => setShowReason(true)}>Add reason…</Button>
            )}
            <Button
              leadingVisual={CheckIcon}
              size="small"
              variant="primary"
              disabled={!!acting}
              onClick={() => act('approve', reason ? {reason} : {})}
            >
              {acting === 'approve' ? 'Approving…' : 'Approve'}
            </Button>
            <Button
              leadingVisual={XIcon}
              size="small"
              disabled={!!acting}
              onClick={() => act('reject', reason ? {reason} : {})}
            >
              {acting === 'reject' ? 'Rejecting…' : 'Reject'}
            </Button>
          </>
        )}
        {awaitingProceed && (
          <span className="run-job-note">Held by a manual environment — proceed it from the run controls.</span>
        )}
        {!finished && !awaitingProceed && (
          <Button
            size="small"
            disabled={!!acting}
            onClick={() => act('cancel')}
          >
            {acting === 'cancel' ? 'Cancelling…' : 'Cancel'}
          </Button>
        )}
        {finished && (
          <Button
            leadingVisual={PlayIcon}
            size="small"
            disabled={!!acting}
            onClick={() => act('rerun')}
          >
            {acting === 'rerun' ? 'Re-running…' : 'Re-run'}
          </Button>
        )}
      </div>
      {expanded && (
        <div className="run-job-logs">
          {logs !== null && (() => {
            // Decompose every record into its dimensions (F-04 generation,
            // F-02 agent). The pane shows ONE generation at a time (picker,
            // newest archived first) and, when the job fanned out to several
            // agents, ONE agent's perspective at a time ('' = the job-level
            // blended log). The file tabs list the selected generation's +
            // agent's records by STEM (the name minus the "#N" suffix).
            const dims = new Map((logs || []).map(l => [l.name, splitLogName(l.name)]));
            const gens = [...new Set([...dims.values()].map(d => d.gen))].sort((a, b) => b - a);
            // DEFENSIVE BINDING: the <select> value MUST be one of its
            // rendered options, or React binds value="" (logging the NaN
            // warning) and the pane BLANKS — and stays blank because the
            // stray state never re-resolves. Whenever logGen/logAgent drift
            // outside the listing (a re-run archived the generation under
            //foot, a refetch is mid-flight), clamp to the closest VALID
            // option: the generation to the newest the listing offers, the
            // agent to one the selected generation actually has. The clamp
            // is DERIVED HERE (not stored), so a later listing that restores
            // the drifted pick still honours it.
            const safeGen = gens.includes(logGen) ? logGen : (gens.length > 0 ? gens[0] : 0);
            const genFiles = (logs || []).filter(l => dims.get(l.name).gen === safeGen);
            // WHEN EACH ATTEMPT STARTED (for the Attempt picker's option
            // labels): gen 0 is the CURRENT attempt — its start is the job's
            // own started_at. An ARCHIVED generation's start is recovered
            // from its EARLIEST log record's createdAt (the first output of
            // the attempt ≈ when the attempt began; the listing carries the
            // RFC3339 string). Unknown instants render as a bare label.
            const genStart = new Map([[0, timestampMillis(field(job, 'started_at', 'StartedAt'))]]);
            for (const logFile of logs || []) {
              const gen = logBaseName(logFile.name).gen;
              if (gen === 0) continue;
              const at = Date.parse(logFile.createdAt || '');
              if (!Number.isFinite(at)) continue;
              const prev = genStart.get(gen);
              if (prev === undefined || at < prev) genStart.set(gen, at);
            }
            // The Agent picker's OPTION LIST is the UNION of the per-
            // generation agent sets ACROSS ALL attempts, NOT the selected
            // generation's records alone: a fan-out job's agents differ
            // BETWEEN attempts (early attempts ran on one agent, later ones
            // on several), and gating the picker on the selected generation
            // made it VANISH whenever that generation held a single agent —
            // hiding the very agents the OTHER attempts produced. Options
            // with no records in the SELECTED generation are rendered
            // DISABLED (with an explanatory title) rather than hidden: the
            // picker stays put, and the select never claims to show an agent
            // whose output is not in view. The selected generation's own set
            // still decides normalization (normalizeAgent prefers the user's
            // pick when the generation offers it).
            const agentsAcrossGens = new Set();
            for (const dim of dims.values()) agentsAcrossGens.add(dim.agent);
            const agents = [...agentsAcrossGens].sort();
            const agentsInGen = new Set(genFiles.map(l => dims.get(l.name).agent));
            // Defensive agent binding (mirrors safeGen): when logAgent is not
            // among the SELECTED generation's agents, clamp to one it HAS
            // (preferring the job-level/blended '' view, else the first), so
            // the Agent <select> never binds a missing option. Derived, not
            // stored — a later listing restoring the pick still honours it.
            const safeAgent = agentsInGen.has(logAgent)
              ? logAgent
              : (agentsInGen.has('') ? '' : ([...agentsInGen].sort()[0] ?? ''));
            const agentFiles = genFiles.filter(l => dims.get(l.name).agent === safeAgent);
            // Combined logs first (the job's whole-output view), then the
            // per-step logs alphabetically.
            const orderedTabs = [...agentFiles].sort((a, b) => {
              const da = dims.get(a.name), db = dims.get(b.name);
              if (da.combined !== db.combined) return da.combined ? -1 : 1;
              return da.stem.localeCompare(db.stem);
            });
            return (
              <>
                {gens.length > 1 && (
                  <div className="run-job-log-gen">
                    <label htmlFor={`job-${jobId}-log-gen`}>Attempt</label>
                    <select
                      id={`job-${jobId}-log-gen`}
                      value={safeGen}
                      onChange={event => {
                        const gen = Number.parseInt(event.target.value, 10);
                        userGenIntent.current = gen;
                        setLogGen(gen);
                        // Keep the agent pick when that agent has records in
                        // the new generation; otherwise normalize to a view
                        // the generation offers. The normalization universe
                        // is the TARGET generation's records (drawn from the
                        // FULL listing — genFiles is keyed by the OLD
                        // generation and intersects the new one to nothing).
                        const agentInGen = [...new Set(
                          (logs || [])
                            .filter(l => logBaseName(l.name).gen === gen)
                            .map(l => splitLogName(l.name).agent))];
                        const effAgent = normalizeAgent(agentInGen, userAgentIntent.current);
                        userAgentIntent.current = effAgent;
                        setLogAgent(effAgent);
                        // Resolve the file over the FULL listing: a momentary
                        // mismatch (records not settled yet) snaps to the
                        // generation's newest record instead of blanking the
                        // pane — the logs must not disappear on a re-run.
                        const preferred = pickPreferredLog(logs || [], gen, effAgent);
                        if (preferred) loadLogFile(preferred.name);
                        else setLogBody('(no output for this attempt)');
                      }}
                    >
                      {gens.map(gen => {
                        // The option text carries WHEN the attempt started
                        // (clock time for today's attempts, date + time for
                        // older ones); an unknown start leaves the bare
                        // label. The full instant also rides the option's
                        // title for hover/screen readers.
                        const base = gen === 0 ? 'Current' : `Previous (#${gen})`;
                        const startedAt = genStart.get(gen);
                        const clock = formatAttemptStart(startedAt);
                        return (
                          <option
                            key={gen}
                            value={gen}
                            title={Number.isFinite(startedAt)
                              ? `Started ${new Date(startedAt).toLocaleString()}`
                              : undefined}
                          >
                            {clock ? `${base} — started ${clock}` : base}
                          </option>
                        );
                      })}
                    </select>
                  </div>
                )}
                {agents.length > 1 && (
                  <div className="run-job-log-gen">
                    <label htmlFor={`job-${jobId}-log-agent`}>Agent</label>
                    <select
                      id={`job-${jobId}-log-agent`}
                      value={safeAgent}
                      onChange={event => {
                        const agent = event.target.value;
                        userAgentIntent.current = agent;
                        setLogAgent(agent);
                        // Same full-listing resolution as the generation
                        // picker: never blank the pane on a momentary
                        // mismatch. Resolved against the SAFE generation (the
                        // one actually rendered), not the possibly-drifted
                        // logGen state.
                        const preferred = pickPreferredLog(logs || [], safeGen, agent);
                        if (preferred) loadLogFile(preferred.name);
                        else setLogBody('(no output from this agent)');
                      }}
                    >
                      {agents.map(agent => (
                        <option
                          key={agent}
                          value={agent}
                          disabled={!agentsInGen.has(agent)}
                          title={agentsInGen.has(agent)
                            ? undefined
                            : 'No output from this agent in the selected attempt.'}
                        >
                          {agent === '' ? 'All agents (blended)' : agent}
                        </option>
                      ))}
                    </select>
                  </div>
                )}
                {orderedTabs.length > 1 && (
                  <div className="run-job-log-files">
                    {orderedTabs.map(logFile => (
                      <button
                        type="button"
                        key={logFile.name}
                        className={logFile.name === logName ? 'run-job-log-file active' : 'run-job-log-file'}
                        onClick={() => loadLogFile(logFile.name)}
                      >
                        {dims.get(logFile.name).stem}
                      </button>
                    ))}
                  </div>
                )}
              </>
            );
          })()}
          <pre className="run-job-log-body">{logBody}</pre>
        </div>
      )}
    </div>
  );
}

// The page: run header (status, version, trigger, timings), the job list, and
// the run-level actions.
export default function RunDetail({pipelineId, runId, onBack}) {
  const [run, setRun] = useState(null);
  const [jobs, setJobs] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [tick, setTick] = useState(0);
  // INLINE RENAME: the run's release name is editable right here (the API
  // knob PUT /api/runs/{id} {"release_name": ...} — the bookkeeping twin of
  // the retarget knobs). Pencil opens the editor; Save posts the trimmed
  // name and re-fetches; Cancel/Esc abandons. Empty submissions are refused
  // (clearing a name is not supported — the run keeps its label).
  const [renaming, setRenaming] = useState(false);
  const [renameDraft, setRenameDraft] = useState('');
  const [savingName, setSavingName] = useState(false);
  const [renameError, setRenameError] = useState('');

  // Fetch the run + its jobs. The run comes from the pipeline's run list
  // (matched by id); the jobs from the pipeline's job list (filtered by
  // run_id).
  const refresh = useCallback(() => {
    const controller = new AbortController();
    Promise.all([
      fetch(`/api/pipelines/${pipelineId}/runs`, {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch(`/api/jobs?pipeline_id=${pipelineId}`, {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
    ])
      .then(([runList, jobList]) => {
        const match = (Array.isArray(runList) ? runList : []).find(
          candidate => String(field(candidate, 'id', 'Id')) === String(runId));
        if (!match) throw new Error(`Run ${runId} not found`);
        setRun(match);
        setJobs((Array.isArray(jobList) ? jobList : []).filter(
          job => String(field(job, 'run_id', 'RunId')) === String(runId)));
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
        setStatus('error');
      });
    return () => controller.abort();
  }, [pipelineId, runId]);

  useEffect(() => refresh(), [refresh, tick]);

  // Debounced bump: any event mentioning this run schedules ONE re-fetch.
  const bumpTimer = React.useRef(null);
  const bump = useCallback(() => {
    clearTimeout(bumpTimer.current);
    bumpTimer.current = setTimeout(() => setTick(value => value + 1), 250);
  }, []);
  useEffect(() => () => clearTimeout(bumpTimer.current), []);

  // Live updates over the shared event bus (opportunistic: a failed socket
  // leaves the manual Refresh in place).
  useEffect(() => {
    let socket;
    try {
      const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      socket = new WebSocket(`${protocol}//${window.location.host}/api/ws`);
    } catch {
      return undefined;
    }
    socket.onmessage = event => {
      let message;
      try {
        message = JSON.parse(event.data);
      } catch {
        return;
      }
      const evt = message.event || message;
      if (evt.type !== 'job_status' && evt.type !== 'run_status') return;
      const touchesRun = String(evt.run_id || '') === String(runId)
        || (evt.job_id && jobs.some(job => String(field(job, 'id', 'Id')) === String(evt.job_id)));
      if (touchesRun) bump();
    };
    return () => socket.close();
  }, [runId, jobs, bump]);

  // Submit the rename: POST the trimmed draft to the run's update endpoint;
  // on success re-fetch (the heading, the runs list's Release column, and the
  // deployment cards all derive from the run's release name).
  const submitRename = useCallback(async () => {
    const trimmed = renameDraft.trim();
    if (!trimmed) {
      setRenameError('A name is required (clearing it is not supported).');
      return;
    }
    setSavingName(true);
    setRenameError('');
    try {
      const response = await fetch(`/api/runs/${encodeURIComponent(runId)}`, {
        method: 'PUT',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({release_name: trimmed}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setRenaming(false);
      setTick(value => value + 1);
    } catch (reason) {
      setRenameError(reason.message);
    } finally {
      setSavingName(false);
    }
  }, [runId, renameDraft]);

  const runStatus = run ? field(run, 'status', 'Status') : undefined;
  const gatedJobs = jobs.filter(job => [8, 9].includes(field(job, 'status', 'Status')));

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">WORKSPACE / PIPELINES / RUN</div>
          {/* The run's PROMINENT title is its release name (the free-form
              human label set at release time); unnamed runs fall back to a
              muted "Unnamed run". The run's id is never displayed. The pencil
              opens the INLINE RENAME editor (PUT /api/runs/{id}). */}
          {renaming ? (
            <div className="run-rename-editor">
              <TextInput
                autoFocus
                value={renameDraft}
                maxLength={255}
                placeholder="e.g. Q4-hardening, hotfix-12-19"
                disabled={savingName}
                onChange={event => setRenameDraft(event.target.value)}
                onKeyDown={event => {
                  if (event.key === 'Escape' && !savingName) setRenaming(false);
                  if (event.key === 'Enter') {
                    event.preventDefault();
                    submitRename();
                  }
                }}
                aria-label="Release name"
              />
              <div className="run-rename-actions">
                <Button size="small" variant="primary" leadingVisual={CheckIcon} disabled={savingName} onClick={submitRename}>
                  {savingName ? 'Saving…' : 'Save'}
                </Button>
                <Button size="small" leadingVisual={XIcon} disabled={savingName} onClick={() => setRenaming(false)}>
                  Cancel
                </Button>
              </div>
              {renameError && <span className="run-rename-error">{renameError}</span>}
            </div>
          ) : (
            <h1 className={`run-title${run && field(run, 'release_name', 'ReleaseName') ? '' : ' run-title-unnamed'}`}>
              {run ? (field(run, 'release_name', 'ReleaseName') || 'Unnamed run') : 'Run'}
              {status === 'ready' && run && (
                <Button
                  size="small"
                  variant="invisible"
                  leadingVisual={PencilIcon}
                  aria-label="Rename this run"
                  title="Rename this run"
                  className="run-rename-pencil"
                  onClick={() => {
                    setRenameDraft(field(run, 'release_name', 'ReleaseName') || '');
                    setRenameError('');
                    setRenaming(true);
                  }}
                />
              )}
            </h1>
          )}
          <p className="subtitle">
            {run
              ? `Triggered by ${field(run, 'trigger', 'Trigger') || 'unknown'} · created ${formatTimestamp(field(run, 'created_at', 'CreatedAt'))}`
              : 'Loading…'}
          </p>
        </div>
        <div className="heading-actions">
          <Button leadingVisual={ArrowLeftIcon} onClick={onBack}>Back to runs</Button>
          <Button leadingVisual={PlayIcon} onClick={() => setTick(value => value + 1)} disabled={status === 'loading'}>
            Refresh
          </Button>
        </div>
      </div>
      {status === 'loading' && <div className="message">Loading run…</div>}
      {status === 'error' && (
        <div className="message error"><strong>Unable to load the run.</strong><span>{error}</span></div>
      )}
      {status === 'ready' && run && (
        <>
          <div className="section-heading run-detail-heading">
            <h2>Status</h2>
            <span
              className={`kind-chip run-status-${runStatus}`}
              title={RUN_STATUS_TITLES[runStatus]}
            >
              {RUN_STATUS_LABELS[runStatus] || String(runStatus ?? '')}
            </span>
            {field(run, 'started_at', 'StartedAt') && (
              <span className="run-detail-times">started {formatTimestamp(field(run, 'started_at', 'StartedAt'))}</span>
            )}
            {field(run, 'finished_at', 'FinishedAt') && (
              <span className="run-detail-times">finished {formatTimestamp(field(run, 'finished_at', 'FinishedAt'))}</span>
            )}
          </div>
          {gatedJobs.length > 0 && (
            <Banner variant="warning" title={`${gatedJobs.length} job${gatedJobs.length > 1 ? 's' : ''} waiting on a gate`}>
              Decide the highlighted job{gatedJobs.length > 1 ? 's' : ''} below to let the run continue.
            </Banner>
          )}
          <div className="section-heading">
            <h2>Jobs</h2>
            {status === 'ready' && <span className="count">{jobs.length}</span>}
          </div>
          <section className="pipeline-list run-job-list" aria-live="polite">
            {jobs.length === 0 && <div className="message">No jobs in this run.</div>}
            {jobs.map(job => (
              <RunJobRow key={field(job, 'id', 'Id')} job={job} onChanged={() => setTick(value => value + 1)}/>
            ))}
          </section>
        </>
      )}
    </>
  );
}