import React, {useCallback, useEffect, useMemo, useRef, useState} from 'react';
import {Banner, Button, SegmentedControl, TextInput} from '@primer/react';
import {ArrowLeftIcon, PlayIcon, SyncIcon} from '@primer/octicons-react';
import {
  field,
  timestampMillis,
  logBaseName,
  splitLogName,
  normalizeAgent,
  pickPreferredLog,
  resolveLogDims,
  genStartTimes,
  formatAttemptStart,
} from './log-utils';

// The LOGS page (/pipelines/<id>/runs/<runId>): ONE pipeline run's output,
// presented as a full-page log viewer instead of the cramped inline pane the
// run detail page used to embed. Layout:
//
//   ┌ heading: release name, status chip, timings, Back / Refresh ┐
//   ├ job rail: one clickable row per job (name, status, env)   ┤
//   └ viewer: Attempt ▸ Agent ▸ file tabs ▸ BIG mono body       ┘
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
// for each state. Kept in sync with run-detail.jsx's copy.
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

// One job's log viewer: the listing fetch, the pick resolution, the body
// fetch, and the picker chrome. Mounted per selected job (keyed by the job
// id), so switching jobs remounts with a clean slate — no stale picks bleed
// across jobs.
function JobLogViewer({job, onEvent}) {
  const jobId = field(job, 'id', 'Id');
  const jobStatus = field(job, 'status', 'Status');
  const [logs, setLogs] = useState(null);       // null = not fetched yet
  const [logBody, setLogBody] = useState('');
  const [logName, setLogName] = useState('');
  // Which attempt GENERATION the pane displays (F-04 log history): 0 = the
  // current attempt (canonical names), N>0 = archived records "#N".
  const [logGen, setLogGen] = useState(0);
  // Which AGENT's logs the pane displays (F-02 log separation): '' = the
  // job-level (blended) log, otherwise an agent-scoped record's agent.
  const [logAgent, setLogAgent] = useState('');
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
    fetch(`/api/jobs/${jobId}/logs/${encodeURIComponent(name)}`)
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
      fetch(`/api/jobs/${jobId}/logs`)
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
  }, [jobId, jobSignature]);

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

  const {dims, gens, safeGen, safeAgent, agents, agentsInGen, orderedTabs} =
    resolveLogDims(logs, logGen, logAgent);
  const genStart = useMemo(() => genStartTimes(logs, job), [logs, job]);

  return (
    <div className="run-logs-viewer">
      <div className="run-logs-pickers">
        {gens.length > 1 && (
          <div className="run-logs-picker">
            <label htmlFor={`logs-job-${jobId}-gen`}>Attempt</label>
            <select
              id={`logs-job-${jobId}-gen`}
              value={safeGen}
              onChange={event => {
                const gen = Number.parseInt(event.target.value, 10);
                userGenIntent.current = gen;
                setLogGen(gen);
                // Keep the agent pick when that agent has records in the new
                // generation; otherwise normalize to a view the generation
                // offers (the universe is the TARGET generation's records,
                // drawn from the FULL listing).
                const agentInGen = [...new Set(
                  (logs || [])
                    .filter(l => logBaseName(l.name).gen === gen)
                    .map(l => splitLogName(l.name).agent))];
                const effAgent = normalizeAgent(agentInGen, userAgentIntent.current);
                userAgentIntent.current = effAgent;
                setLogAgent(effAgent);
                // Resolve the file over the FULL listing: a momentary
                // mismatch snaps to the generation's newest record instead
                // of blanking the pane.
                const preferred = pickPreferredLog(logs || [], gen, effAgent);
                if (preferred) loadLogFile(preferred.name);
                else setLogBody('(no output for this attempt)');
              }}
            >
              {gens.map(gen => {
                // The option text carries WHEN the attempt started (clock
                // time for today's attempts, date + time for older ones); an
                // unknown start leaves the bare label.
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
          <div className="run-logs-picker">
            <label htmlFor={`logs-job-${jobId}-agent`}>Agent</label>
            <select
              id={`logs-job-${jobId}-agent`}
              value={safeAgent}
              onChange={event => {
                const agent = event.target.value;
                userAgentIntent.current = agent;
                setLogAgent(agent);
                // Same full-listing resolution as the generation picker,
                // resolved against the SAFE generation (the one actually
                // rendered).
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
          <div className="run-logs-tabs" role="tablist" aria-label="Log files">
            {orderedTabs.map(logFile => (
              <button
                type="button"
                role="tab"
                aria-selected={logFile.name === logName}
                key={logFile.name}
                className={logFile.name === logName ? 'run-logs-tab active' : 'run-logs-tab'}
                onClick={() => loadLogFile(logFile.name)}
              >
                {dims.get(logFile.name).stem}
              </button>
            ))}
          </div>
        )}
      </div>
      {logs === null ? (
        <pre className="run-logs-body" tabIndex={0}>Loading logs…</pre>
      ) : (
        <LogBody body={logBody} />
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

// splitInvocationBlock splits a log body into its OPTIONAL leading parameter
// block and the rest. The block is recognised ONLY when the body opens with
// the divider, so arbitrary output that merely CONTAINS a divider line
// mid-stream is never mistaken for the boundary. Returns {params, rest}
// (params null when there is no leading block).
function splitInvocationBlock(body) {
  if (!body.startsWith(LOG_DIVIDER)) return {params: null, rest: body};
  const closing = body.indexOf('\n' + LOG_DIVIDER, LOG_DIVIDER.length);
  if (closing === -1) return {params: null, rest: body}; // unclosed: not our block
  const params = body.slice(LOG_DIVIDER.length, closing).replace(/^\n/, '');
  const rest = body.slice(closing + LOG_DIVIDER.length + 1);
  return {params, rest};
}

// LogBody renders a log file's text. When the body opens with the shell
// handler's divider-framed parameter block, that block is presented as a
// COLLAPSIBLE disclosure (collapsed by default — the output is what matters,
// the invocation is reference) and the command's output renders below it at
// full height. Bodies without the leading block (other step types, or output
// with no invocation echo) render as a single plain <pre>, exactly as before.
function LogBody({body}) {
  const {params, rest} = splitInvocationBlock(body);
  if (params === null) {
    return <pre className="run-logs-body" tabIndex={0}>{body}</pre>;
  }
  return (
    <div className="run-logs-collapse">
      <details className="run-logs-invocation">
        <summary>
          <span className="run-logs-invocation-chevron" aria-hidden="true">▸</span>
          <span className="run-logs-invocation-label">Show command</span>
        </summary>
        <pre className="run-logs-invocation-body">{params}</pre>
      </details>
      <pre className="run-logs-body" tabIndex={0}>{rest}</pre>
    </div>
  );
}

// The page: heading (release name, status, timings), the job rail, and the
// selected job's log viewer.
export default function RunLogs({pipelineId, runId, onBack}) {
  const [run, setRun] = useState(null);
  const [jobs, setJobs] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [tick, setTick] = useState(0);
  // The selected job's id (null = auto-select the first job once loaded).
  const [selectedJobId, setSelectedJobId] = useState(null);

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

  // Debounced bump: any event touching this run schedules ONE re-fetch.
  const bumpTimer = useRef(null);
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

  const runStatus = run ? field(run, 'status', 'Status') : undefined;
  // The selected job: the user's pick when it still exists in the run, else
  // the FIRST job (auto-selection — the viewer is never empty while the run
  // has jobs).
  const selectedJob = jobs.find(job => String(field(job, 'id', 'Id')) === String(selectedJobId))
    || jobs[0]
    || null;

  return (
    <>
      <div className="page-heading run-logs-heading">
        <div>
          <div className="eyebrow">WORKSPACE / PIPELINES / RUN / LOGS</div>
          <h1 className={`run-title${run && field(run, 'release_name', 'ReleaseName') ? '' : ' run-title-unnamed'}`}>
            {run ? (field(run, 'release_name', 'ReleaseName') || 'Unnamed run') : 'Run'}
          </h1>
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
                  const jobStatusMeta = JOB_STATUS_META[field(job, 'status', 'Status')]
                    || {label: String(field(job, 'status', 'Status') ?? ''), tone: 'muted'};
                  const isSelected = selectedJob && String(jobId) === String(field(selectedJob, 'id', 'Id'));
                  const gated = [8, 9, 10].includes(field(job, 'status', 'Status'));
                  return (
                    <button
                      type="button"
                      key={jobId}
                      className={`run-logs-rail-item${isSelected ? ' active' : ''}${gated ? ' gated' : ''}`}
                      aria-current={isSelected ? 'true' : undefined}
                      onClick={() => setSelectedJobId(jobId)}
                    >
                      <span className="run-logs-rail-name">{field(job, 'name', 'Name')}</span>
                      <span className="run-logs-rail-chips">
                        {field(job, 'environment', 'Environment') && (
                          <span className="role-chip">{field(job, 'environment', 'Environment')}</span>
                        )}
                        <span className={`kind-chip job-status-${jobStatusMeta.tone}`}>{jobStatusMeta.label}</span>
                      </span>
                    </button>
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
                  />
                )}
              </div>
            </div>
          )}
        </>
      )}
    </>
  );
}
