import React, {useCallback, useEffect, useMemo, useRef, useState} from 'react';
import {Banner, Button, Dialog, SegmentedControl, TextInput, ToggleSwitch} from '@primer/react';
import {SelectPicker} from '../components/SelectPicker';
import {ArrowLeftIcon, CheckIcon, PencilIcon, PlayIcon, ScreenFullIcon, ScreenNormalIcon, StopIcon, SyncIcon, XIcon} from '@primer/octicons-react';
import {
  field,
  timestampMillis,
  logBaseName,
  splitLogName,
  normalizeAgent,
  pickPreferredLog,
  resolveStepLogForAgent,
  resolveStepLogForGen,
  resolveLogDims,
  genStartTimes,
  formatAttemptStart,
  stripLogStamps,
  localizeLogStamps,
} from '../lib/log-utils';
import {apiFetch, apiWebSocketURL} from '../lib/session';

// The LOGS page (/pipelines/<id>/runs/<runId>): ONE pipeline run's output,
// presented as a full-page log viewer instead of the cramped inline pane the
// run detail page used to embed. Layout:
//
//   ┌ heading: release name, status chip, timings, Back / Refresh ┐
//   ├ job rail: one clickable row per job (name, status, env) +  ┤
//   │  the selected job's steps nested beneath it                 ┤
//   └ viewer: Attempt ▸ Agent ▸ BIG mono body                   ┘
//
// The selected job's logs are fetched LAZILY (the listing on selection, the
// body per file/tab click) and kept LIVE: the shared event bus
// (GET /api/ws) pushes job_status events; any event touching the selected
// job (or the run) re-fetches the listing, so a re-run's freshly-sealed
// generations and the incoming attempt's output appear without a manual
// refresh. The socket is opportunistic: if it fails, the page still works
// (manual Refresh).
//
// The picker choreography (generation/agent resolution, defensive select
// binding, drift healing, the seq guard against out-of-order bodies, the
// bounded retry for the re-run/log-finalization race) is inherited VERBATIM
// from the run detail page's battle-tested inline pane — the log-name
// parsing lives in ./log-utils, shared by both surfaces.

// Format a protobuf Timestamp for display; '—' when absent.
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

// The job status enum (mirrors the API's JobStatus), with the chip tone used
// for each state. Kept in sync with run-detail.jsx's copy. States 8 and 10
// are the SAME decision point wearing different clothes (8 = the worker is
// still resident at the gate; 10 = F-13.1 parked it — the worker evaporated,
// the execution checkpointed) — the USER-facing label is unified so a gate
// reads identically wherever the job paused (the residency nuance is an
// implementation detail, not something to ask the approver to interpret).
const JOB_STATUS_META = {
  1: {label: 'pending', tone: 'muted'},
  2: {label: 'running', tone: 'running'},
  3: {label: 'succeeded', tone: 'success'},
  4: {label: 'failed', tone: 'danger'},
  5: {label: 'cancelled', tone: 'muted'},
  6: {label: 'timed out', tone: 'danger'},
  7: {label: 'skipped', tone: 'muted'},
  8: {label: 'gated', tone: 'gate'},
  9: {label: 'awaiting proceed', tone: 'gate'},
  10: {label: 'gated', tone: 'gate'},
};

// The run status enum (mirrors the API's RunStatus; the API marshals the
// proto enum as its NUMBER). Kept in sync with index.jsx's copy.
const RUN_STATUS_LABELS = {
  1: 'pending',
  2: 'running',
  3: 'succeeded',
  4: 'failed',
  5: 'cancelled',
  6: 'gated',
};

const RUN_STATUS_TITLES = {
  6: 'Gated — every in-flight job is paused at a gate (approval / manual proceed); the run waits on a decision.',
};

// Derive a job's STEP MODEL from its spec + log listing, for the rail's
// nested step list. A step's LABEL prefers its authored NAME (F-21.1.2 —
// the name now survives the definition → instance → wire journey), falling
// back to the positional "Step <i+1>" for steps authored without one (older
// runs predate the fix). The command is surfaced as a subtitle so an
// unnamed step is still recognizable. A step counts as RAN once its
// per-step log file exists (steps run in order, so "has logs" =
// "reached/ran") — an honest signal, NOT a fabricated pass/fail (the job
// row carries no per-step results on this path). Returns [] when the job
// has no spec steps.
// Whether the API injected an environment-approval gate ahead of the spec
// at dispatch (F-17): the gate is NOT in the stored spec, so the executor
// numbers the spec's steps from 1 (their log files are "step1.…", not
// "step0.…") and the gate's output lives in "environment-approval.…". Evidence
// is the gate's step_result (present once it ran) or approval_step while the
// job is gated (cleared on resolution).
function hasInjectedGate(job) {
  if (field(job, 'approval_step', 'ApprovalStep') === 'environment-approval') return true;
  const results = field(job, 'step_results', 'StepResults') || [];
  return results.some(result => field(result, 'name', 'Name') === 'environment-approval');
}

function deriveSteps(job, logs) {
  const specSteps = field(field(job, 'spec', 'Spec'), 'steps', 'Steps') || [];
  if (specSteps.length === 0) return [];
  // DISPLAY STEPS: when the API injected an environment-approval gate, the
  // gate is a REAL first step of the execution (its own log file, its own
  // step_result) even though it is absent from the stored spec — prepend it
  // so the rail shows it and the positional stems line up with the files the
  // executor wrote (spec steps shift by one: "step1", not "step0"). Without
  // this the gate's jump fell through to the combined log, blending the
  // approval lines with the first real step's output.
  const displaySteps = hasInjectedGate(job)
    ? [{name: 'environment-approval', type: 'approval', params: {}, __injectedGate: true}, ...specSteps]
    : specSteps;
  // WHICH STEP OWNS THE PAUSE: the job row records the gate step's name
  // (approval_step) while it awaits approval (8) or sits parked at a gate
  // (10) — F-13/F-13.1. Matching it against a step's addressing stem marks
  // the WAITING step so the rail can dress it distinctly (green "ran" dots
  // alone cannot say WHERE the job is paused).
  //
  // A LEADING-EDGE gate (F-13.1: the spec's HEAD step is an approval, so the
  // gate synthesizes at dispatch with NO worker) records a POSITIONAL name
  // ("step0") or the fixed "environment-approval" — neither matches an
  // authored step's stem. Recognise those synthetic names and fall back to
  // the HEAD step (a leading-edge gate is, by definition, the first step).
  const jobStatusCode = field(job, 'status', 'Status');
  const gated = [8, 10].includes(jobStatusCode);
  const gateStepName = gated ? (field(job, 'approval_step', 'ApprovalStep') || '') : '';
  const syntheticGateName = gateStepName === 'step0' || gateStepName === 'environment-approval';
  const isWaitingStep = (i, stem) => {
    if (!gated) return false;
    if (syntheticGateName) return i === 0; // leading-edge gate = the head step
    return gateStepName === stem;           // a named mid-job gate
  };
  // The set of per-step log stems present in the CURRENT generation, for the
  // selected agent view ('' = job-level). A step is "ran" iff its per-step
  // log file is in the listing. The file's stem is the step's ADDRESSING
  // NAME (F-21.1.2): the authored name when the step carries one, the
  // positional "step<i>" otherwise — mirrored here so the ran-check and the
  // click-to-jump resolve the SAME file the API wrote.
  // Two stem sets: ANY generation (a step that ran in some attempt) and the
  // CURRENT attempt's files — gen-0 records, plus archived ("#N") records
  // CREATED at/after the job's started_at (a re-run that appended onto the
  // outgoing episode's record leaves its current-attempt output in a "#N"
  // blob created during the previous episode, so the time test alone is
  // not enough — gen-0 files cover the normal case, and the frontier rule
  // below covers the shared-blob case).
  const ranStems = new Set();
  const ranStemsByName = new Set();
  const currentStems = new Set();
  const currentStemsByName = new Set();
  const startedAtMs = timestampMillis(field(job, 'started_at', 'StartedAt'));
  const stemOf = (i, name) => name ? name.replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 64) : `step${i}`;
  for (const logFile of logs || []) {
    const dims = splitLogName(logFile.name);
    if (dims.combined) continue; // per-step records only
    const m = /^step(\d+)\./.exec(dims.stem);
    const stem = dims.stem.split('.')[0];
    if (m) ranStems.add(Number(m[1]));
    ranStemsByName.add(stem);
    const isCurrent = dims.gen === 0
      || (Number.isFinite(startedAtMs) && Date.parse(logFile.createdAt || '') >= startedAtMs);
    if (isCurrent) {
      if (m) currentStems.add(Number(m[1]));
      currentStemsByName.add(stem);
    }
  }
  // WHICH STEP IS IN FLIGHT / ENDED THE JOB: the job row carries no
  // per-step results, but steps run in order, so the LAST step with a
  // CURRENT-attempt log file is the frontier — while the job runs (status
  // 2) it is the step currently executing; when the job failed (4) or timed
  // out (6) it is the step that ended it. Gates (waiting) outrank both.
  const hasCurrent = (i, name) => name ? currentStemsByName.has(stemOf(i, name)) : currentStems.has(i);
  let frontierIndex = -1;
  for (let i = displaySteps.length - 1; i >= 0; i--) {
    if (hasCurrent(i, field(displaySteps[i], 'name', 'Name') || '')) { frontierIndex = i; break; }
  }
  const isRunningStep = i => jobStatusCode === 2 && i === frontierIndex;
  const isFailedStep = i => (jobStatusCode === 4 || jobStatusCode === 6) && i === frontierIndex;
  // A step counts as ran when it is at/beyond... at or before the frontier
  // AND has a log file in ANY generation (the shared-blob case: the
  // current attempt's step-1 output lives in a "#N" record created during
  // the previous episode, so the current-set test alone misses it).
  const ranWithinFrontier = (i, name) =>
    i <= frontierIndex
    && (name ? ranStemsByName.has(stemOf(i, name)) : ranStems.has(i));
  return displaySteps.map((step, i) => {
    const command = field(field(step, 'params', 'Params'), 'command', 'Command');
    const commandString = field(command, 'string', 'String') || '';
    const name = field(step, 'name', 'Name') || '';
    // The step's log-addressing stem: its authored name when present (sanitized
    // the same way the API sanitizes segments — letters/digits/._- only),
    // the positional "step<i>" otherwise.
    const stem = name
      ? name.replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 64)
      : `step${i}`;
    return {
      index: i,
      // Friendly first: the authored name when present, the positional
      // label otherwise. The injected environment gate wears its readable
      // label, not the internal stem.
      label: step.__injectedGate ? 'Environment approval' : (name || `Step ${i + 1}`),
      command: commandString,
      ran: ranWithinFrontier(i, name),
      // The log file this step's output lives under, for the click-to-jump.
      logStem: stem,
      // True when this step IS the gate the job is paused at (awaits
      // approval / parked) — the rail dresses it in the attention tone.
      waiting: isWaitingStep(i, stem),
      // Frontier inferences (see above): the step currently executing
      // (yellow dot) or the step that ended a failed/timed-out job (red).
      running: !isWaitingStep(i, stem) && isRunningStep(i),
      failed: !isWaitingStep(i, stem) && isFailedStep(i),
    };
  });
}

// findStepFile resolves a step's log file for a jump: the file in the
// SELECTED generation for the SELECTED agent first (agent-scoped
// "<stem>.<agent>.log", else job-level "<stem>.log"); when the selected
// generation has no record for the step (the job was cancelled before
// reaching it, or the step only ran in an earlier attempt), the NEWEST
// generation that does — so clicking a step always shows its output
// instead of leaving the previous step's body standing.
function findStepFile(logs, wanted, gen, agent) {
  const files = logs || [];
  const isStepFile = (f, g) => {
    const d = splitLogName(f.name);
    return d.gen === g && !d.combined && d.stem.startsWith(wanted + '.');
  };
  const inGen = files.filter(f => isStepFile(f, gen));
  const ownAgent = inGen.find(f => splitLogName(f.name).agent === agent);
  if (ownAgent) return ownAgent;
  if (inGen.length > 0) return inGen[0];
  const gens = [...new Set(files.map(f => splitLogName(f.name).gen))].sort((a, b) => b - a);
  for (const g of gens) {
    if (g === gen) continue;
    const inOlder = files.filter(f => isStepFile(f, g));
    const own = inOlder.find(f => splitLogName(f.name).agent === agent);
    if (own) return own;
    if (inOlder.length > 0) return inOlder[0];
  }
  return null;
}

// The pickers below use the shared SelectPicker (./select-picker) — the
// app-wide select standard: a Primer SelectPanel popover (rounded, themed
// ActionList) behind an input-dressed anchor, instead of a native <select>
// whose OS-painted popup cannot be themed. The Attempt picker hides its
// filter row (2–4 attempts never warrant a search box); the Agent picker
// keeps it for type-ahead over big fleets.

// One job's log viewer: the listing fetch, the pick resolution, the body
// fetch, and the picker chrome. Mounted per selected job (keyed by the job
// id), so switching jobs remounts with a clean slate — no stale picks bleed
// across jobs. `onSelectStep` reports the derived step model up to the rail;
// `focusStep` ({jobId, index, stem}) is the rail's jump-to-step directive
// (null when idle) — the viewer loads that step's log when it matches this
// job; `onFocusStep` lets the viewer SELF-SELECT the first step when the page
// arrived without a URL-steered pick; `urlSeedPending` tells the viewer a
// ?step= seed is inbound (suppressing the auto-select until it lands).
function JobLogViewer({job, onEvent, onSelectStep, focusStep, onFocusStep, urlSeedPending, onLogChunk}) {
  const jobId = field(job, 'id', 'Id');
  const jobStatus = field(job, 'status', 'Status');
  const [logs, setLogs] = useState(null);       // null = not fetched yet
  const [logBody, setLogBody] = useState('');
  const [logName, setLogName] = useState('');
  // The Attempt and Agent pickers are SelectPickers (shared select standard);
  // their open/filter state lives inside the component.
  // Which attempt GENERATION the pane displays (F-04 log history): 0 = the
  // current attempt (canonical names), N>0 = archived records "#N".
  const [logGen, setLogGen] = useState(0);
  // Which AGENT's logs the pane displays (F-02 log separation): '' = the
  // job-level (blended) log, otherwise an agent-scoped record's agent.
  const [logAgent, setLogAgent] = useState('');
  // Whether the pane SHOWS the per-line emission stamps the API persists
  // ("2026-12-23T10:12:49.123Z ..." prefixes). OFF (default) strips them —
  // the clean output users expect; ON reveals the full stamped lines. A pure
  // RENDER-TIME transform of the stored text (see stripLogStamps), so the
  // toggle never refetches and the stored bytes stay canonical.
  const [showTimestamps, setShowTimestamps] = useState(false);
  // FULLSCREEN: the whole viewer (picker strip included) expands to a
  // fixed viewport-filling overlay so long logs get the full screen.
  // State only — the pickers, invocation block, and body all stay mounted
  // and keep their state; CSS does the geometry.
  const [fullscreen, setFullscreen] = useState(false);
  useEffect(() => {
    if (!fullscreen) return undefined;
    const onKeyDown = event => {
      if (event.key === 'Escape') setFullscreen(false);
    };
    document.addEventListener('keydown', onKeyDown);
    // Lock the page behind the overlay so wheel/scroll stays in the pane.
    const previousOverflow = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    return () => {
      document.removeEventListener('keydown', onKeyDown);
      document.body.style.overflow = previousOverflow;
    };
  }, [fullscreen]);
  // The user's EXPLICIT picker intents, distinct from what the pane ENDS UP
  // showing: a re-run archives the current attempt, so a refetch may SNAP
  // the view somewhere else. Recording the intent separately lets the
  // refetch honour the pick when the listing offers it again — and snap BACK
  // to "Current" once the incoming attempt's logs land.
  const userGenIntent = useRef(0);
  const userAgentIntent = useRef('');
  // Monotonic guard for OUT-OF-ORDER body fetches: only the LATEST request
  // may write the pane, so a slow stale response can never blank fresh
  // content.
  const bodySeq = useRef(0);
  const logsLoaded = useRef(false);

  // The refetch TRIGGER: the job's attempt/status/finished_at signature. A
  // re-run resets attempt to 1 and cycles status, ENDING on the same
  // signature it started from — folding in finished_at (microsecond
  // precision) makes EVERY completion a distinct signature, forcing the
  // reload that grows the Attempt picker.
  const finishedAt = timestampMillis(field(job, 'finished_at', 'FinishedAt'));
  const jobSignature = `${field(job, 'attempt', 'Attempt')}:${jobStatus}:${finishedAt}`;
  const prevSignature = useRef(jobSignature);
  useEffect(() => {
    if (prevSignature.current !== jobSignature) {
      prevSignature.current = jobSignature;
      logsLoaded.current = false; // the listing changed underneath us
    }
  }, [jobSignature]);

  // Fetch one log file's body into the pane (seq-guarded against stale
  // responses).
  const loadLogFile = useCallback((name) => {
    const seq = ++bodySeq.current;
    setLogName(name);
    apiFetch(`/api/jobs/${jobId}/logs/${encodeURIComponent(name)}`)
      .then(response => (response.ok ? response.text() : null))
      .then(text => {
        if (seq !== bodySeq.current) return;
        setLogBody(text === null ? '(unable to load)' : (text || '(empty)'));
      });
  }, [jobId]);

  useEffect(() => {
    if (logsLoaded.current) return undefined;
    logsLoaded.current = true;
    let mounted = true;
    let retryTimer = null;
    // One listing pass: fetch the file list, resolve the picks, fetch the
    // chosen body. Invoked AGAIN (bounded) when the CURRENT attempt has no
    // records yet — a re-run archives them moments before the incoming
    // attempt's logs land, and a fast job can finish before the records
    // become visible, so the status-event-driven refetch races the log
    // finalization. The delayed retries catch "Current" when the records
    // arrive, with no manual refresh.
    const loadOnce = () => {
      const seq = ++bodySeq.current;
      apiFetch(`/api/jobs/${jobId}/logs`)
        .then(response => (response.ok ? response.json() : []))
        .then(list => {
          if (!mounted) return;
          const files = Array.isArray(list) ? list : [];
          setLogs(files);
          // Generation resolution, in priority order:
          //   1. the user's intent IF the fresh listing still offers it;
          //   2. the CURRENT attempt (gen 0) — restoring "Current" the
          //      moment the incoming attempt's logs land;
          //   3. the NEWEST archived generation when gen 0 has no records
          //      yet (a re-run JUST archived the outgoing attempt and the
          //      incoming one has not logged) — the logs must not disappear.
          // CRITICAL: effGen is ALWAYS a generation the listing actually
          // contains, so the Attempt <select> never binds a missing option.
          const gens = [...new Set(files.map(f => logBaseName(f.name).gen))];
          const effGen = gens.includes(userGenIntent.current) ? userGenIntent.current
            : gens.includes(0) ? 0
              : (gens.length > 0 ? Math.max(...gens) : 0);
          setLogGen(effGen);
          // The agent universe is effGen's OWN records (normalizing across
          // ALL generations could pick an agent with no records in effGen —
          // an empty pane). effAgent is ALWAYS an agent effGen offers (or ''
          // when effGen has none).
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
          return apiFetch(`/api/jobs/${jobId}/logs/${encodeURIComponent(preferred.name)}`)
            .then(response => (response.ok ? response.text() : ''));
        })
        .then(text => {
          // The seq guard: a newer fetch (a file-tab click, a later refetch)
          // owns the pane — discard this stale response.
          if (seq !== bodySeq.current) return;
          if (mounted && text !== null && text !== undefined) setLogBody(text || 'No output.');
        })
        .catch(() => {
          // Surface the failure AND reset the latch so a later refetch retries.
          logsLoaded.current = false;
          if (mounted && seq === bodySeq.current) setLogBody('Unable to load logs.');
        });
    };
    loadOnce();
    // BOUNDED RETRY: when the CURRENT attempt has no records yet (the re-run
    // raced the log finalization), re-check twice (~1 s apart) so "Current"
    // appears the moment the incoming attempt's logs land. Capped so a job
    // that legitimately produces no output does not spin forever.
    retryTimer = setTimeout(function retry(pass) {
      if (!mounted) return;
      apiFetch(`/api/jobs/${jobId}/logs`)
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
      // Re-arm the latch: React StrictMode mounts, unmounts (running this
      // cleanup), then remounts — refs survive the cycle, so without this
      // reset the second mount bails out on the latch while the first
      // mount's response was discarded by the mounted guard, leaving the
      // pane stuck on "Loading logs…" forever.
      logsLoaded.current = false;
      clearTimeout(retryTimer);
    };
  }, [jobId, jobSignature]);

  // LIVE POLL: while the job is RUNNING (status 2), re-fetch the CURRENT
  // file's body every 2s so a long step's output grows in place — the
  // status-event refetch only fires when the job transitions, so without
  // this the pane would sit frozen until the step ends. Only the body is
  // re-fetched (not the listing), so the pickers and step model are
  // undisturbed. Scroll is preserved: if the user was pinned to the bottom
  // they stay pinned (new lines appear under them); otherwise their
  // scrollTop is restored after the re-render. Stops the moment the job
  // leaves the running state (the signature effect re-fetches the listing
  // then, as before).
  const logNameRef = useRef('');
  useEffect(() => { logNameRef.current = logName; }, [logName]);
  const logsRef = useRef(null);
  useEffect(() => { logsRef.current = logs; }, [logs]);
  // LIVE REFRESH: the page's socket forwards `job_log` events (one per
  // chunk the API persisted) for this job. An event for the file currently
  // on screen marks it dirty; a 500ms throttle then re-fetches the file
  // ONCE, so a burst of lines coalesces into one request and the pane
  // always shows the persisted, stamped bytes. The 2s poll below stays
  // as the safety net (socket drop, missed events).
  const refreshTimer = useRef(null);
  const refreshDirty = useRef(false);
  const refreshViewedFile = useCallback(() => {
    const name = logNameRef.current;
    if (!name) return;
    const bodyEl = document.querySelector('.run-logs-body');
    const wasPinned = bodyEl
      && bodyEl.scrollHeight - bodyEl.scrollTop - bodyEl.clientHeight < 24;
    const prevScrollTop = bodyEl ? bodyEl.scrollTop : 0;
    const seq = ++bodySeq.current;
    apiFetch(`/api/jobs/${jobId}/logs/${encodeURIComponent(name)}`)
      .then(response => (response.ok ? response.text() : null))
      .then(text => {
        if (seq !== bodySeq.current || text === null) return;
        setLogBody(text || '(empty)');
        requestAnimationFrame(() => {
          const el = document.querySelector('.run-logs-body');
          if (!el) return;
          if (wasPinned) el.scrollTop = el.scrollHeight;
          else el.scrollTop = prevScrollTop;
        });
      })
      .catch(() => {});
  }, [jobId]);
  useEffect(() => () => { if (refreshTimer.current) clearTimeout(refreshTimer.current); }, []);
  // LISTING REFRESH: the step rail's "ran" dots derive from the listing,
  // which otherwise only refetches on status transitions — so a step that
  // starts mid-job would stay hollow (and unclickable) until the job ends.
  // When a chunk names a per-step file the listing does not have yet,
  // re-fetch ONLY the listing (throttled to 1s) so the new step lights up
  // and becomes clickable. The body and picks are untouched.
  const listingTimer = useRef(null);
  const refreshListing = useCallback(() => {
    apiFetch(`/api/jobs/${jobId}/logs`)
      .then(response => (response.ok ? response.json() : null))
      .then(list => { if (Array.isArray(list)) setLogs(list); })
      .catch(() => {});
  }, [jobId]);
  useEffect(() => () => { if (listingTimer.current) clearTimeout(listingTimer.current); }, []);
  const handleLogChunk = useCallback((evt) => {
    if (!evt || String(evt.job_id) !== String(jobId)) return;
    const viewed = logNameRef.current;
    if (!viewed) return;
    if (evt.step_log && !(logsRef.current || []).some(f => f.name === evt.step_log)
      && !listingTimer.current) {
      listingTimer.current = setTimeout(() => {
        listingTimer.current = null;
        refreshListing();
      }, 1000);
    }
    // The chunk belongs to the viewed file when it is the combined log
    // (evt.log) or the per-step file (evt.step_log, computed Go-side).
    if (evt.log !== viewed && evt.step_log !== viewed) return;
    refreshDirty.current = true;
    if (!refreshTimer.current) {
      refreshTimer.current = setTimeout(() => {
        refreshTimer.current = null;
        if (refreshDirty.current) {
          refreshDirty.current = false;
          refreshViewedFile();
        }
      }, 500);
    }
  }, [jobId, refreshViewedFile, refreshListing]);
  useEffect(() => { onLogChunk?.(handleLogChunk); }, [onLogChunk, handleLogChunk]);
  useEffect(() => {
    if (jobStatus !== 2) return undefined;
    const timer = setInterval(() => {
      const name = logNameRef.current;
      if (!name) return;
      const bodyEl = document.querySelector('.run-logs-body');
      const wasPinned = bodyEl
        && bodyEl.scrollHeight - bodyEl.scrollTop - bodyEl.clientHeight < 24;
      const prevScrollTop = bodyEl ? bodyEl.scrollTop : 0;
      const seq = ++bodySeq.current;
      apiFetch(`/api/jobs/${jobId}/logs/${encodeURIComponent(name)}`)
        .then(response => (response.ok ? response.text() : null))
        .then(text => {
          if (seq !== bodySeq.current || text === null) return;
          setLogBody(text || '(empty)');
          // Restore scroll after React re-renders the body.
          requestAnimationFrame(() => {
            const el = document.querySelector('.run-logs-body');
            if (!el) return;
            if (wasPinned) el.scrollTop = el.scrollHeight;
            else el.scrollTop = prevScrollTop;
          });
        })
        .catch(() => {});
    }, 2000);
    return () => clearInterval(timer);
  }, [jobId, jobStatus]);

  // BODY SYNC: heal the DRIFT between the stored pick and the listing — when
  // the STORED logGen is no longer offered (a re-run archived the generation
  // the pane was showing), snap it (and the agent) to what the listing DOES
  // offer and load that body, so the picker and the pane never disagree.
  useEffect(() => {
    if (logs === null) return;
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
  }, [logs, logGen, loadLogFile]);

  const {gens, safeGen, safeAgent, agents, agentsInGen} =
    resolveLogDims(logs, logGen, logAgent);
  const genStart = useMemo(() => genStartTimes(logs, job), [logs, job]);

  // The step model for the rail's nested list (spec steps + which ran, judged
  // by log presence). Reported UPWARD (in an effect — calling setState during
  // render would risk a loop) so the rail can render it under the selected
  // job; the rail's step click calls back in via focusStep.
  const steps = useMemo(() => deriveSteps(job, logs), [job, logs]);
  useEffect(() => {
    onSelectStep?.(steps);
  }, [steps, onSelectStep]);

  // JUMP TO A STEP: the rail's step click carries the step's log-addressing
  // STEM (its authored name when it has one — F-21.1.2 — else the positional
  // "step<i>"); resolve it to the CONCRETE file in the current view (the
  // agent-scoped "<stem>.<agent>.log" when fanned out, else "<stem>.log") and
  // load it. Falls back to the combined log when the step has no file yet.
  // AUTO-SELECT: when this job has NO directive of its own (focusStep is
  // null, or it belongs to ANOTHER job — a stale directive left over from a
  // job switch must not block this job's auto-select) and no URL seed is
  // pending, the FIRST step is selected — the viewer opens on something
  // meaningful instead of the blended job log. The latch is PER DIRECTIVE
  // OBJECT (fires once per focusStep identity), so a job switch re-arms it.
  const autoSelectedFor = useRef({});
  useEffect(() => {
    // urlSeedPending lives in the PAGE (RunLogs) and arrives as a prop: the
    // viewer must not reference an undeclared identifier.
    const mine = focusStep && String(focusStep.jobId) === String(jobId);
    if (mine || autoSelectedFor.current === focusStep || urlSeedPending || steps.length === 0) return;
    autoSelectedFor.current = focusStep;
    onFocusStep?.({index: 0, stem: steps[0].logStem});
  }, [focusStep, steps, onFocusStep, urlSeedPending, jobId]);
  // The LAST directive APPLIED to a listing: the jump effect below fires on
  // [focusStep] alone, so a directive that arrives BEFORE the log listing
  // (the auto-select fires the moment the step model derives — the listing
  // is still in flight) found no files and was silently DROPPED; the
  // listing's own default (the combined all-steps log) then stood. Tracking
  // the applied directive lets the listing-reconciliation effect REPLAY it
  // once the files arrive — the viewer opens on the step, not the blend.
  const appliedDirective = useRef(null);
  useEffect(() => {
    // Compare as STRINGS: the job id arrives as a number from the API while
    // the rail sets focusStep.jobId as a string, so a strict !== would never
    // match and the jump would silently do nothing.
    if (!focusStep || String(focusStep.jobId) !== String(jobId)) return;
    appliedDirective.current = focusStep;
    const wanted = focusStep.stem || `step${focusStep.index}`;
    const match = findStepFile(logs, wanted, safeGen, safeAgent);
    if (match) loadLogFile(match.name);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [focusStep]);
  // LISTING RECONCILIATION: when a FRESH listing arrives while a directive
  // is outstanding (arrived before the files, or the files landed late),
  // re-resolve it against the new listing and load the match. Guards: only
  // when the pane is NOT already showing the directive's file (no reload
  // churn on every refetch), and only while the directive's job is the
  // selected one.
  useEffect(() => {
    if (logs === null || !appliedDirective.current) return;
    const directive = appliedDirective.current;
    if (String(directive.jobId) !== String(jobId)) return;
    const wanted = directive.stem || `step${directive.index}`;
    const match = findStepFile(logs, wanted, safeGen, safeAgent);
    if (match && match.name !== logName) loadLogFile(match.name);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [logs]);

  return (
    <div className={`run-logs-viewer${fullscreen ? ' run-logs-viewer-fullscreen' : ''}`}>
      <div className="run-logs-pickers">
        {gens.length > 1 && (() => {
          // The attempt items: text carries WHEN the attempt started (clock
          // time for today's attempts, date + time for older ones); an
          // unknown start leaves the bare label. Hoisted so the anchor can
          // quote the SAME text for the selected generation.
          const genOptions = gens.map(gen => {
            const base = gen === 0 ? 'Current' : `Previous (#${gen})`;
            const startedAt = genStart.get(gen);
            const clock = formatAttemptStart(startedAt);
            return {value: String(gen), label: clock ? `${base} — started ${clock}` : base};
          });
          return (
            <div className="run-logs-picker">
              <span className="run-logs-picker-label" id={`logs-job-${jobId}-gen-label`}>Attempt</span>
              {/* Shared SelectPicker (SelectPanel popover): the OPTION LIST
                  is a rounded, styled ActionList instead of the OS's square
                  paint. Selection mirrors the old onChange semantics exactly
                  (intent refs, agent renormalisation, full-listing file
                  resolution). */}
              <SelectPicker
                aria-labelledby={`logs-job-${jobId}-gen-label`}
                value={String(safeGen)}
                onChange={event => {
                  const gen = Number.parseInt(event.target.value, 10);
                  if (Number.isNaN(gen)) return;
                  userGenIntent.current = gen;
                  setLogGen(gen);
                  // Keep the agent pick when that agent has records in the
                  // new generation; otherwise normalize to a view the
                  // generation offers (the universe is the TARGET
                  // generation's records, drawn from the FULL listing).
                  const agentInGen = [...new Set(
                    (logs || [])
                      .filter(l => logBaseName(l.name).gen === gen)
                      .map(l => splitLogName(l.name).agent))];
                  const effAgent = normalizeAgent(agentInGen, userAgentIntent.current);
                  userAgentIntent.current = effAgent;
                  setLogAgent(effAgent);
                  // PRESERVE THE VIEWED STEP: switching attempts should
                  // show the SAME step's log from the new generation, not
                  // snap to the generation's combined (all-steps) log.
                  // The rail's directive names the viewed step even when
                  // the pane currently shows the combined log (a step
                  // with no record in the outgoing generation); fall
                  // back to the current file's stem when no directive
                  // is outstanding.
                  const viewedStem = focusStep?.stem || (logName ? splitLogName(logName).stem : '');
                  const sameStep = viewedStem
                    ? resolveStepLogForGen(logs || [], viewedStem, gen, effAgent)
                    : null;
                  if (sameStep) {
                    loadLogFile(sameStep.name);
                  } else {
                    const preferred = pickPreferredLog(logs || [], gen, effAgent);
                    if (preferred) loadLogFile(preferred.name);
                    else setLogBody('(no output for this attempt)');
                  }
                }}
                options={genOptions}
                placeholder="Choose an attempt…"
              />
            </div>
          );
        })()}
        {agents.length > 1 && (() => {
          // Agents WITHOUT records in the selected attempt stay listed
          // (discoverability) but inert — mirroring the old <option
          // disabled> behaviour. The type-ahead filter narrows the LIST
          // only; the anchor quotes the UNFILTERED selection (a pick that
          // the current filter hides must still show on the face).
          const agentOptions = agents.map(agent => ({
            value: agent,
            label: agent === '' ? 'All agents (blended)' : agent,
            disabled: !agentsInGen.has(agent),
          }));
          return (
            <div className="run-logs-picker">
              <span className="run-logs-picker-label" id={`logs-job-${jobId}-agent-label`}>Agent</span>
              <SelectPicker
                aria-labelledby={`logs-job-${jobId}-agent-label`}
                value={safeAgent}
                onChange={event => {
                  const agent = event.target.value;
                  userAgentIntent.current = agent;
                  setLogAgent(agent);
                  // PRESERVE THE VIEWED STEP: switching agents should show
                  // the SAME step's log for the new agent, not snap to the
                  // agent's combined (all-steps) log. Resolve the current
                  // file's step for the new agent first; only when that
                  // agent has no record for the step fall back to the
                  // combined/preferred log (the generation picker's
                  // resolution, against the SAFE generation).
                  const sameStep = resolveStepLogForAgent(logs || [], logName, safeGen, agent);
                  if (sameStep) {
                    loadLogFile(sameStep.name);
                  } else {
                    const preferred = pickPreferredLog(logs || [], safeGen, agent);
                    if (preferred) loadLogFile(preferred.name);
                    else setLogBody('(no output from this agent)');
                  }
                }}
                options={agentOptions}
                placeholder="Choose an agent…"
                filterable
              />
            </div>
          );
        })()}
        {/* The TIMESTAMPS toggle: the API persists every log line with an
            RFC3339-millis emission-stamp prefix; this switch decides whether
            the pane STRIPS them (off — the clean output) or REVEALS them (on).
            A render-time transform of the stored text, so toggling never
            refetches. Sits at the strip's RIGHT edge, separated from the
            pickers. Primer's ToggleSwitch is a switch + status captions, so
            it pairs with a plain text label (aria-labelledby) rather than
            carrying the meaning in its own on/off text. */}
        <div className="run-logs-picker run-logs-picker-timestamps">
          <span className="run-logs-picker-label" id={`logs-job-${jobId}-timestamps-label`}>Timestamps</span>
          <ToggleSwitch
            id={`logs-job-${jobId}-timestamps`}
            checked={showTimestamps}
            onChange={setChecked => setShowTimestamps(setChecked)}
            size="small"
            aria-labelledby={`logs-job-${jobId}-timestamps-label`}
            buttonLabelOn=""
            buttonLabelOff=""
          />
        </div>
        {/* The FULLSCREEN toggle: expands the whole viewer (pickers,
            invocation block, body) to fill the viewport. Escape exits. */}
        <Button
          size="small"
          variant="invisible"
          leadingVisual={fullscreen ? ScreenNormalIcon : ScreenFullIcon}
          aria-label={fullscreen ? 'Exit fullscreen' : 'Expand to fullscreen'}
          title={fullscreen ? 'Exit fullscreen (Esc)' : 'Expand to fullscreen'}
          onClick={() => setFullscreen(value => !value)}
        />
      </div>
      {logs === null ? (
        <pre className="run-logs-body" tabIndex={0}>Loading logs…</pre>
      ) : (
        <LogBody body={logBody} showTimestamps={showTimestamps} />
      )}
    </div>
  );
}

// The divider the shell handler frames its echoed invocation with (mirrors
// internal/stephandlers/shell.go's `divider`). A log body that OPENS with the
// divider carries the job's PARAMETER BLOCK (the `$ <exe> <args>` invocation,
// plus any shell:/workdir: lines) between the two rules; everything after the
// closing rule is the command's OUTPUT. Splitting on it lets the parameter
// block COLLAPSE (GitHub-Actions-style) instead of pushing the output down.
const LOG_DIVIDER = '-'.repeat(72);

// A line is a DIVIDER when it is exactly 72 dashes, optionally preceded by an
// RFC3339-millis emission stamp + " │ " separator (the API's per-line
// prefix). Tested per line so the split is stamp-aware: the same body splits
// identically with or without the persisted prefixes.
const LOG_STAMP_PREFIX_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z │ /;
function isDividerLine(line) {
  const ds = line.indexOf(LOG_DIVIDER);
  if (ds === -1) return false;
  if (ds !== 0 && !(line[ds - 1] === ' ' && LOG_STAMP_PREFIX_RE.test(line.slice(0, ds)))) return false;
  return ds + LOG_DIVIDER.length === line.length; // the dashes fill the line's tail
}

// splitInvocationBlock splits a log body into its OPTIONAL leading parameter
// block and the rest. The block is recognised ONLY when the body's FIRST LINE
// is a divider, so arbitrary output that merely CONTAINS a divider line
// mid-stream is never mistaken for the boundary. Returns {params, rest}
// (params null when there is no leading block). The fragments PRESERVE any
// emission stamps (the split is line-structural), so the timestamps toggle
// still governs what the pane shows.
function splitInvocationBlock(body) {
  const firstNl = body.indexOf('\n');
  const firstLineEnd = firstNl === -1 ? body.length : firstNl;
  if (!isDividerLine(body.slice(0, firstLineEnd))) return {params: null, rest: body};
  // Walk the lines AFTER the opening one, hunting the closing divider. Track
  // the closing line's START (closingStart) and END (closingEnd, past its
  // newline) so the fragments slice cleanly around it.
  let cursor = firstNl === -1 ? body.length : firstNl + 1;
  let closingStart = -1;
  let closingEnd = -1; // index just past the closing divider's newline
  while (cursor <= body.length) {
    const nl = body.indexOf('\n', cursor);
    const lineEnd = nl === -1 ? body.length : nl;
    if (isDividerLine(body.slice(cursor, lineEnd))) {
      closingStart = cursor;
      closingEnd = lineEnd;
      break;
    }
    if (nl === -1) break;
    cursor = nl + 1;
  }
  if (closingStart === -1) return {params: null, rest: body}; // unclosed: not our block
  // params = the lines BETWEEN the two dividers (after the opening line's
  // newline, up to — but not including — the closing line); rest = everything
  // after the closing line (past its newline; empty when it is the last line).
  const params = body.slice(firstLineEnd + 1, closingStart);
  const rest = body.slice(Math.min(closingEnd + 1, body.length));
  return {params, rest};
}

// StampedLines renders a LOCALISED log fragment as structured rows: each
// stamped line becomes a flex row — a fixed-width TIMESTAMP GUTTER (faint
// colour, so the stamp reads as metadata, not content) + the log text in
// the pane's primary colour. Unstamped lines (legacy records, or a line that
// lacks a well-formed stamp) render as plain text rows with an empty gutter,
// keeping the alignment. Used ONLY when the timestamps toggle is on; the
// off state keeps the plain <pre> (no gutter, no per-line DOM churn).
//
// The stamp/text split is LOCALE-AGNOSTIC: it cuts on the " │ " separator
// the API persists (the first occurrence), never on a date-shape regex —
// Intl.DateTimeFormat renders the stamp in whatever shape the viewer's
// locale dictates (en-US "12/23/2026, 11:47:09.611 AM", de-DE
// "23.12.2026, 11:47:09,611", ja-JP "2026/12/23 11:47:09.611"), and a
// shape regex would silently miss every non-US locale. A line is stamped
// iff it contains the separator AND the head parses as a date.
function StampedLines({text, className}) {
  const lines = text.split('\n');
  return (
    <div className={className} tabIndex={0}>
      {lines.map((line, i) => {
        const sep = line.indexOf(' │ ');
        if (sep > 0 && !Number.isNaN(Date.parse(line.slice(0, sep)))) {
          return (
            <div className="run-logs-line" key={i}>
              <span className="run-logs-line-stamp">{line.slice(0, sep)}</span>
              <span className="run-logs-line-text">{line.slice(sep + 3)}</span>
            </div>
          );
        }
        return <div className="run-logs-line" key={i}><span className="run-logs-line-text">{line}</span></div>;
      })}
    </div>
  );
}

// LogBody renders a log file's text. When the body opens with the shell
// handler's divider-framed parameter block, that block is presented as a
// COLLAPSIBLE disclosure (collapsed by default — the output is what matters,
// the invocation is reference) and the command's output renders below it at
// full height. Bodies without the leading block (other step types, or output
// with no invocation echo) render as a single plain <pre>, exactly as before.
//
// showTimestamps decides whether the per-line emission stamps the API
// persists are STRIPPED (off — the clean output) or SHOWN IN THE VIEWER'S
// LOCAL TIMEZONE (on). The invocation-block split is stamp-aware
// (splitInvocationBlock recognises a divider line with or without its
// prefix), so it runs on the RAW body and the fragments keep their stamps;
// the toggle then strips or localises them. With timestamps on, the fragments
// render as StampedLines (faint timestamp gutter + primary-colour text);
// with them off, as plain <pre> text.
function LogBody({body, showTimestamps}) {
  const {params, rest} = splitInvocationBlock(body);
  // Timestamps ON: reveal the stamps, converted to the viewer's LOCAL
  // timezone (the stored bytes stay canonical UTC; conversion happens only
  // here, at display). OFF: strip them for the clean output.
  const renderParams = showTimestamps ? localizeLogStamps(params) : stripLogStamps(params);
  const renderRest = showTimestamps ? localizeLogStamps(rest) : stripLogStamps(rest);
  if (params === null) {
    return showTimestamps
      ? <StampedLines text={renderRest} className="run-logs-body" />
      : <pre className="run-logs-body" tabIndex={0}>{renderRest}</pre>;
  }
  return (
    <div className="run-logs-collapse">
      <details className="run-logs-invocation">
        <summary>
          <span className="run-logs-invocation-chevron" aria-hidden="true">▸</span>
          <span className="run-logs-invocation-label">Show command</span>
        </summary>
        {showTimestamps
          ? <StampedLines text={renderParams} className="run-logs-invocation-body" />
          : <pre className="run-logs-invocation-body">{renderParams}</pre>}
      </details>
      {showTimestamps
        ? <StampedLines text={renderRest} className="run-logs-body" />
        : <pre className="run-logs-body" tabIndex={0}>{renderRest}</pre>}
    </div>
  );
}

// The page: heading (release name, status, timings), the job rail, and the
// selected job's log viewer. `job` + `step` are the URL-carried selection
// (?job=<id>&step=<stem>): when present they drive the viewer's initial
// pick (shareable deep-links). The job id is REQUIRED for the link to be
// unambiguous — step names are only unique WITHIN a job, so a bare ?step=
// (legacy links) falls back to the first job. When absent the page
// AUTO-SELECTS the first step of the selected job once its model loads.
export default function RunLogs({pipelineId, runId, job, step, onBack, can}) {
  const canDo = typeof can === 'function' ? can : () => true;
  const [run, setRun] = useState(null);
  const [jobs, setJobs] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [tick, setTick] = useState(0);
  // INLINE RENAME of the run's title (its release name): the pencil beside
  // the heading opens an editor; Save PUTs the trimmed name to
  // /api/runs/{id} and re-fetches. Empty submissions are refused (clearing a
  // name is not supported — the run keeps its label).
  const [renaming, setRenaming] = useState(false);
  const [renameDraft, setRenameDraft] = useState('');
  const [savingName, setSavingName] = useState(false);
  const [renameError, setRenameError] = useState('');
  // The selected job's id (null = auto-select the first job once loaded).
  const [selectedJobId, setSelectedJobId] = useState(null);
  // The SELECTED job's step model (reported up by its viewer): the rail
  // renders it as a nested list under the job. Empty until the viewer loads.
  const [stepModel, setStepModel] = useState([]);
  // The rail's jump-to-step directive ({jobId, index, at}); the viewer loads
  // that step's log when it matches. Fresh object identity each click, so
  // repeat clicks on the same step re-fire.
  const [focusStep, setFocusStep] = useState(null);
  // The SELECTED job's ACTION state (restore of the run-detail page's job
  // actions, lost in the logs-page reshape): acting = the in-flight action
  // name (disables sibling buttons), actionError = the last failure (banner),
  // reason/dialogOpen = the optional decision reason collected in a DIALOG
  // popped up when the approve play-button is pressed.
  const [acting, setActing] = useState('');
  const [actionError, setActionError] = useState('');
  const [reason, setReason] = useState('');
  const [approveDialogOpen, setApproveDialogOpen] = useState(false);
  // The job the approve dialog is deciding — the job whose rail button was
  // clicked, NOT the selected job. The rail's approve buttons sit beside
  // every gated row, so binding the dialog to `selectedJob` (the first job
  // by default) silently approved the WRONG job: the dialog named Alpha
  // while the user clicked Delta, the POST hit the already-resolved job, and
  // the scheduler no-op'd it ("already resolved or not awaiting") — the
  // pipeline looked stuck at "awaiting approval" forever.
  const [approveJobId, setApproveJobId] = useState(null);
  // Stable callbacks: the viewer reports its step model up; the rail's step
  // click sets the jump directive (fresh object identity each click, so repeat
  // clicks on the same step re-fire) AND rewrites the URL so the selection
  // is shareable (history.replaceState — a step click is refinement of the
  // current page, not a new destination; Back still leaves the run).
  const handleSelectStep = useCallback((steps) => setStepModel(steps), []);
  const jumpToStep = useCallback((jobId, index, stem) => {
    setFocusStep({jobId, index, stem, at: Date.now()});
    // The URL carries BOTH the job and the step: a bare ?step= is ambiguous
    // (step names repeat across jobs), so every rewrite writes ?job= too.
    const url = new URL(window.location.href);
    if (jobId) url.searchParams.set('job', String(jobId));
    if (stem) url.searchParams.set('step', stem);
    else url.searchParams.delete('step');
    window.history.replaceState({}, '', url.pathname + url.search);
  }, []);

  // URL-SEEDED SELECTION: the ?job=<id>&step=<stem> params (parsed by the
  // router) aim the viewer at that step of that job. Applied ONCE per arrival
  // (a ref remembers the last-applied value) so later step clicks don't
  // fight it; a step param that names no step of the job is ignored (the
  // auto-select/default governs). The seed is REGISTERED SYNCHRONOUSLY (a
  // ref the auto-select respects) so a cold load of a deep link never races
  // the viewer's first-mount auto-select into step 0. A legacy ?step=-only
  // link (no ?job=) falls back to the FIRST job — the old behaviour.
  const appliedStep = useRef(null);
  const urlSeedPending = useRef(Boolean(step));
  useEffect(() => {
    if (!step || appliedStep.current === step) return;
    // The seed is applied ONLY once the jobs have ARRIVED: consuming it
    // before then (the obvious order) burns the seed on the empty-jobs pass —
    // the effect re-runs when jobs land but the appliedStep guard returns
    // early, the viewer's auto-select (whose pending-flag just cleared) steals
    // the moment, and the deep link silently degrades to step 0.
    const seededJob = job
      ? jobs.find(candidate => String(field(candidate, 'id', 'Id')) === String(job))
      : jobs[0];
    if (!seededJob) return;
    appliedStep.current = step;
    urlSeedPending.current = false;
    const jobId = field(seededJob, 'id', 'Id');
    // Links written before the injected-gate fix aimed at "step0" (the
    // misaligned first step); with the gate prepended, that stem is the
    // gate's own file now.
    const seededStem = step === 'step0' && hasInjectedGate(seededJob) ? 'environment-approval' : step;
    setSelectedJobId(jobId);
    setFocusStep({jobId: String(jobId), index: -1, stem: seededStem, at: Date.now()});
  }, [step, job, jobs]);

  // Fetch the run + its jobs. The run comes from the pipeline's run list
  // (matched by id); the jobs from the pipeline's job list (filtered by
  // run_id).
  const refresh = useCallback(() => {
    const controller = new AbortController();
    Promise.all([
      apiFetch(`/api/pipelines/${pipelineId}/runs`, {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      apiFetch(`/api/jobs?pipeline_id=${pipelineId}`, {signal: controller.signal}).then(response => {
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

  // Debounced bump: any event touching this run schedules ONE re-fetch.
  const bumpTimer = useRef(null);
  const bump = useCallback(() => {
    clearTimeout(bumpTimer.current);
    bumpTimer.current = setTimeout(() => setTick(value => value + 1), 250);
  }, []);
  useEffect(() => () => clearTimeout(bumpTimer.current), []);

  // Live updates over the shared event bus (opportunistic: a failed socket
  // leaves the manual Refresh in place). The viewer registers its chunk
  // handler here (a ref, so the socket effect does not re-subscribe per
  // render).
  const logChunkHandler = useRef(null);
  useEffect(() => {
    let socket;
    try {
      socket = new WebSocket(apiWebSocketURL());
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
      if (evt.type === 'job_log') {
        // Forward to the viewer (it filters by the viewed file); the
        // viewer batches appends every 500ms.
        if (evt.job_id && jobs.some(job => String(field(job, 'id', 'Id')) === String(evt.job_id))) {
          logChunkHandler.current?.(evt);
        }
        return;
      }
      if (evt.type !== 'job_status' && evt.type !== 'run_status') return;
      const touchesRun = String(evt.run_id || '') === String(runId)
        || (evt.job_id && jobs.some(job => String(field(job, 'id', 'Id')) === String(evt.job_id)));
      if (touchesRun) bump();
    };
    return () => socket.close();
  }, [runId, jobs, bump]);

  // Submit the rename: PUT the trimmed draft to the run's update endpoint;
  // on success re-fetch (the heading, the runs list's Release column, and
  // the deployment cards all derive from the run's release name).
  const submitRename = useCallback(async () => {
    const trimmed = renameDraft.trim();
    if (!trimmed) {
      setRenameError('A name is required (clearing it is not supported).');
      return;
    }
    setSavingName(true);
    setRenameError('');
    try {
      const response = await apiFetch(`/api/runs/${encodeURIComponent(runId)}`, {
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
  // The selected job: the user's pick when it still exists in the run, else
  // the FIRST job (auto-selection — the viewer is never empty while the run
  // has jobs).
  const selectedJob = jobs.find(job => String(field(job, 'id', 'Id')) === String(selectedJobId))
    || jobs[0]
    || null;

  // Fire ONE job action (POST /api/jobs/{id}/<verb>) and refresh afterwards;
  // failures surface as a dismissible banner. Mirrors the run-detail page's
  // act(): the actions the logs page owes the user (re-run a finished job,
  // cancel a live one, decide a gate).
  const act = useCallback(async (jobId, verb, body) => {
    setActing(verb);
    setActionError('');
    try {
      const response = await apiFetch(`/api/jobs/${jobId}/${verb}`, {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body || {}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setReason('');
      setApproveDialogOpen(false);
      refresh();
    } catch (cause) {
      setActionError(cause.message);
    } finally {
      setActing('');
    }
  }, [refresh]);

  // The selected job's action eligibility (statuses mirror the run-detail
  // page's copies): FINISHED = terminal family eligible for RE-RUN;
  // CANCELLABLE = queued/running; gate states (8/10) get APPROVE/REJECT.
  const selectedJobStatus = selectedJob ? field(selectedJob, 'status', 'Status') : undefined;
  const selectedFinished = [3, 4, 5, 6, 7].includes(selectedJobStatus);
  const selectedAwaitingApproval = selectedJobStatus === 8 || selectedJobStatus === 10;
  const selectedCanCancel = [1, 2].includes(selectedJobStatus);

  return (
    <>
      <div className="page-heading run-logs-heading">
        <div>
          <div className="eyebrow">WORKSPACE / PIPELINES / RUN / LOGS</div>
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
              {status === 'ready' && run && canDo('runs.can-trigger', pipelineId) && (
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
          <Button leadingVisual={SyncIcon} onClick={() => setTick(value => value + 1)} disabled={status === 'loading'}>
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
          {actionError && (
            <Banner variant="critical" title={actionError} onDismiss={() => setActionError('')}/>
          )}
          {jobs.length === 0 ? (
            <div className="message empty">
              <span className="empty-icon"><PlayIcon size={20} /></span>
              <strong>No jobs in this run</strong>
              <span>The run has no job instances to show logs for.</span>
            </div>
          ) : (
            <div className="run-logs-layout">
              {/* The JOB RAIL: one clickable row per job. The selected job
                  wears the accent rail; gated jobs wear the attention tone
                  so decision points pop out of the rail. */}
              <nav className="run-logs-rail" aria-label="Jobs in this run">
                {jobs.map(job => {
                  const jobId = field(job, 'id', 'Id');
                  const jobStatusCode = field(job, 'status', 'Status');
                  const jobStatusMeta = JOB_STATUS_META[jobStatusCode]
                    || {label: String(jobStatusCode ?? ''), tone: 'muted'};
                  const isSelected = selectedJob && String(jobId) === String(field(selectedJob, 'id', 'Id'));
                  const gated = [8, 9, 10].includes(jobStatusCode);
                  // The job's OWN actions ride beside it in the rail: STOP
                  // cancels a live job, PLAY approves a waiting gate (via a
                  // reason dialog), SYNC re-runs a finished one. Icon-only
                  // buttons with tooltips — the rail stays compact.
                  const jobFinished = [3, 4, 5, 6, 7].includes(jobStatusCode);
                  const jobAwaitingApproval = jobStatusCode === 8 || jobStatusCode === 10;
                  const jobCanCancel = [1, 2].includes(jobStatusCode);
                  return (
                    <div className="run-logs-rail-group" key={jobId}>
                      <div className="run-logs-rail-row">
                        <button
                          type="button"
                          className={`run-logs-rail-item${isSelected ? ' active' : ''}${gated ? ' gated' : ''}`}
                          aria-current={isSelected ? 'true' : undefined}
                          onClick={() => {
                            setSelectedJobId(jobId);
                            // Keep the URL job-aware: the previous job's
                            // ?step= belongs to the PREVIOUS job, so drop it
                            // (the new job's auto-select writes its own
                            // ?job=&step= once its model loads).
                            const url = new URL(window.location.href);
                            url.searchParams.set('job', String(jobId));
                            url.searchParams.delete('step');
                            window.history.replaceState({}, '', url.pathname + url.search);
                          }}
                        >
                          <span className="run-logs-rail-name">{field(job, 'name', 'Name')}</span>
                          <span className="run-logs-rail-chips">
                            {field(job, 'environment', 'Environment') && (
                              <span className="role-chip">{field(job, 'environment', 'Environment')}</span>
                            )}
                            <span className={`kind-chip job-status-${jobStatusMeta.tone}`}>{jobStatusMeta.label}</span>
                          </span>
                        </button>
                        <span className="run-logs-rail-actions">
                          {jobAwaitingApproval && canDo('jobs.can-approve', pipelineId) && (
                            <button
                              type="button"
                              className="run-logs-rail-action approve"
                              title="Approve this job's gate"
                              aria-label="Approve"
                              disabled={!!acting}
                              onClick={event => {
                                event.stopPropagation();
                                setReason('');
                                // Decide THE CLICKED job (not the selected one):
                                // the dialog and its POST bind to this id.
                                setApproveJobId(jobId);
                                setApproveDialogOpen(true);
                              }}
                            >
                              <PlayIcon size={14}/>
                            </button>
                          )}
                          {jobCanCancel && canDo('runs.can-cancel', pipelineId) && (
                            <button
                              type="button"
                              className="run-logs-rail-action cancel"
                              title="Cancel this job"
                              aria-label="Cancel"
                              disabled={!!acting}
                              onClick={event => {
                                event.stopPropagation();
                                act(jobId, 'cancel');
                              }}
                            >
                              <StopIcon size={14}/>
                            </button>
                          )}
                          {jobFinished && canDo('runs.can-trigger', pipelineId) && (
                            <button
                              type="button"
                              className="run-logs-rail-action rerun"
                              title="Re-run this job"
                              aria-label="Re-run"
                              disabled={!!acting}
                              onClick={event => {
                                event.stopPropagation();
                                act(jobId, 'rerun');
                              }}
                            >
                              <SyncIcon size={14}/>
                            </button>
                          )}
                        </span>
                      </div>
                      {/* The SELECTED job's STEPS nest beneath it (the
                          job→steps tree). Only the selected job expands — the
                          rail stays scannable with many jobs. The step model
                          is reported up by the viewer (empty until it loads,
                          and cleared on job switch). A single-step job shows
                          its one step too: the list is the job's outline,
                          not just a navigation aid. */}
                      {isSelected && stepModel.length > 0 && (
                        <ul className="run-logs-steps" aria-label="Steps in this job">
                          {stepModel.map(step => {
                            // Match by INDEX (normal jumps/auto-select) OR by STEM
                            // (a ?step= deep link seeds index:-1 — the stem is all
                            // it knows until the listing resolves it — so without
                            // this the deep-linked step would show its log but its
                            // chip would never light up).
                            const isFocused = focusStep && focusStep.jobId === String(jobId) &&
                              (focusStep.index === step.index || (!!focusStep.stem && focusStep.stem === step.logStem));
                            return (
                              <li key={step.index}>
                                <button
                                  type="button"
                                  className={`run-logs-step${isFocused ? ' active' : ''}${step.ran ? ' ran' : ''}${step.waiting ? ' waiting' : ''}`}
                                  title={step.command || step.label}
                                  onClick={() => jumpToStep(String(jobId), step.index, step.logStem)}
                                >
                                  <span className={`run-logs-step-dot${step.waiting ? ' waiting' : step.running ? ' running' : step.failed ? ' failed' : step.ran ? ' done' : ''}`} aria-hidden="true"/>
                                  <span className="run-logs-step-label">{step.label}</span>
                                  {step.waiting && (
                                    <span className="run-logs-step-waiting">gated</span>
                                  )}
                                  {step.running && (
                                    <span className="run-logs-step-running">running</span>
                                  )}
                                  {step.failed && (
                                    <span className="run-logs-step-failed">failed</span>
                                  )}
                                  {step.command && (
                                    <span className="run-logs-step-command">{step.command}</span>
                                  )}
                                </button>
                              </li>
                            );
                          })}
                        </ul>
                      )}
                    </div>
                  );
                })}
              </nav>
              {/* The VIEWER: the selected job's logs, full-height. Keyed by
                  the job id so switching jobs remounts with clean picker
                  state. */}
              <div className="run-logs-main">
                {selectedJob && (
                  <JobLogViewer
                    key={field(selectedJob, 'id', 'Id')}
                    job={selectedJob}
                    onEvent={bump}
                    onSelectStep={handleSelectStep}
                    focusStep={focusStep}
                    onFocusStep={({index, stem}) => jumpToStep(String(field(selectedJob, 'id', 'Id')), index, stem)}
                    urlSeedPending={urlSeedPending.current}
                    onLogChunk={handler => { logChunkHandler.current = handler; }}
                  />
                )}
              </div>
            </div>
          )}
        </>
      )}
      {/* The APPROVE reason dialog: popping up when the gate's play-button
          is pressed, collecting the optional decision reason, and submitting
          on confirm. Escape/backdrop/X cancel without deciding. Bound to
          the CLICKED job (approveJobId), not the selected job. */}
      {approveDialogOpen && (() => {
        const approveJob = jobs.find(job => String(field(job, 'id', 'Id')) === String(approveJobId));
        if (!approveJob) return null;
        return (
        <Dialog
          title="Approve gate"
          subtitle={`${field(approveJob, 'name', 'Name')} is waiting at an approval gate.${field(approveJob, 'approval_message', 'ApprovalMessage') ? ` ${field(approveJob, 'approval_message', 'ApprovalMessage')}` : ''}`}
          width="medium"
          onClose={() => setApproveDialogOpen(false)}
          footerButtons={[
            {
              content: 'Cancel',
              buttonType: 'default',
              onClick: () => setApproveDialogOpen(false),
            },
            {
              content: acting === 'approve' ? 'Approving…' : 'Approve',
              buttonType: 'primary',
              autoFocus: true,
              disabled: !!acting,
              onClick: () => act(field(approveJob, 'id', 'Id'), 'approve', reason ? {reason} : {}),
            },
          ]}
        >
          <Dialog.Body>
            <label className="run-logs-dialog-reason-label" htmlFor="approve-reason">Reason (optional)</label>
            <textarea
              id="approve-reason"
              className="run-logs-reason"
              value={reason}
              onChange={event => setReason(event.target.value)}
              placeholder="Why is this gate approved?"
              rows={3}
              autoFocus
            />
          </Dialog.Body>
        </Dialog>
        );
      })()}
    </>
  );
}
