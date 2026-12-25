import React, {useCallback, useEffect, useMemo, useRef, useState} from 'react';
import {Button} from '@primer/react';
import {SyncIcon} from '@primer/octicons-react';
import {navigate} from '../lib/router';
import {ListSearch, filterItems} from '../components/ListControls';
import {SelectPicker} from '../components/SelectPicker';
import {field} from '../lib/log-utils';
import {pipelineId, pipelineName, pipelineDescription, pipelineLabels} from '../lib/pipeline';

// The OVERVIEW page (/overview): every pipeline × every environment, showing
// what release is DEPLOYED or RUNNING in each environment. One aggregated
// request (GET /api/overview) returns the whole board: the environment
// columns plus, per pipeline, one cell per column carrying EVERY decisive
// run newest-first (candidates[0] is the headline). A cell is classified
// server-side from the newest run that touched the environment, walking
// backwards until a decisive state:
//   running (2)            → running (yellow)
//   gated (8/9/10)         → gated (blue)
//   failed / timed out     → failed (red)
//   succeeded (3)          → deployed (green)
// pending / cancelled / skipped runs are skipped over (an older deployed
// release still stands). No qualifying run → idle ("—").
//
// TWO CONTROLS shape the board:
//   • SHOW (multi-select dropdown): which states appear at all — Running,
//     Failed, Gated, Completed (deployed), Idle. A cell shows only when its
//     chosen display candidate is in the set; pipelines with no visible
//     cell drop out. Default: all five.
//   • DISPLAY (single-select dropdown): which candidate a cell displays
//     when several are checked — the first checked state in priority order
//     running → failed → current (deployed) → gated → idle. So with
//     Gated + Completed checked, a gated cell shows its last deployed
//     release instead of the gate. Default: running (the headline).
// The search filter matches pipeline name, description, and labels — the
// same accessors as the pipelines list.

const STATE_FILTERS = [
  {value: 'running', label: 'Running'},
  {value: 'failed', label: 'Failed'},
  {value: 'gated', label: 'Gated'},
  {value: 'deployed', label: 'Completed'},
  {value: 'idle', label: 'Idle'},
];

// Display priority, highest first: the first checked state in this order
// wins when a cell has candidates in several checked states.
const DISPLAY_PRIORITY = ['running', 'failed', 'deployed', 'gated', 'idle'];

const CELL_LABELS = {
  running: 'running',
  gated: 'gated',
  failed: 'failed',
  deployed: 'deployed',
  idle: '—',
};

// Relative age for a protobuf Timestamp ("2m ago", "3h ago", "2d ago");
// falls back to a short date for anything older than a month. Future
// stamps (clock skew) clamp to "just now".
function formatRelativeTime(timestamp) {
  const seconds = timestamp ? field(timestamp, 'seconds', 'Seconds') : undefined;
  if (typeof seconds !== 'number') return '—';
  const ageSeconds = Math.max(0, Date.now() / 1000 - seconds);
  if (ageSeconds < 60) return 'just now';
  if (ageSeconds < 3600) return `${Math.floor(ageSeconds / 60)}m ago`;
  if (ageSeconds < 86400) return `${Math.floor(ageSeconds / 3600)}h ago`;
  if (ageSeconds < 2592000) return `${Math.floor(ageSeconds / 86400)}d ago`;
  return new Date(seconds * 1000).toLocaleDateString();
}

// Full localized datetime for the tile's tooltip ("Finished Dec 25, 2026,
// 1:34:12 PM" / "Started …").
function describeTimestamp(timestamp, kind) {
  const seconds = timestamp ? field(timestamp, 'seconds', 'Seconds') : undefined;
  if (typeof seconds !== 'number') return '';
  return `${kind} ${new Date(seconds * 1000).toLocaleString()}`;
}

// Which candidate a cell displays under the current controls: the first
// checked state in DISPLAY_PRIORITY order that has a candidate; idle only
// when the cell has no candidates at all. Returns null when the cell has
// no candidate in the checked set (the cell hides).
function pickDisplayCandidate(cell, shownStates, displayPreference) {
  const candidates = Array.isArray(field(cell, 'candidates', 'Candidates'))
    ? field(cell, 'candidates', 'Candidates')
    : [];
  const ordered = DISPLAY_PRIORITY.filter(state => shownStates.includes(state));
  // The display preference leads when checked; the rest follow in priority
  // order, so an unchecked preference never forces an unseen state.
  const preferenceFirst = displayPreference && shownStates.includes(displayPreference)
    ? [displayPreference, ...ordered.filter(state => state !== displayPreference)]
    : ordered;
  for (const state of preferenceFirst) {
    const candidate = candidates.find(entry => field(entry, 'state', 'State') === state);
    if (candidate) return {state, run: field(candidate, 'run', 'Run'), candidate};
  }
  if (shownStates.includes('idle') && candidates.length === 0) {
    return {state: 'idle', run: null};
  }
  return null;
}

export default function Overview() {
  const [board, setBoard] = useState(null);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [query, setQuery] = useState('');
  const [shownStates, setShownStates] = useState(STATE_FILTERS.map(filter => filter.value));
  const [displayPreference, setDisplayPreference] = useState('running');
  const [tick, setTick] = useState(0);

  const refresh = useCallback(() => {
    const controller = new AbortController();
    setStatus('loading');
    fetch('/api/overview', {signal: controller.signal})
      .then(r => {
        if (!r.ok) throw new Error(`Request failed (${r.status})`);
        return r.json();
      })
      .then(data => {
        setBoard({
          environments: Array.isArray(data?.environments) ? data.environments : [],
          rows: Array.isArray(data?.rows) ? data.rows : [],
        });
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
        setStatus('error');
      });
    return () => controller.abort();
  }, []);

  useEffect(() => refresh(), [refresh, tick]);

  // Live updates: any job/run status change re-fetches (debounced), so a
  // running cell flips to deployed/gated without a manual refresh.
  const bumpTimer = useRef(null);
  const bump = useCallback(() => {
    clearTimeout(bumpTimer.current);
    bumpTimer.current = setTimeout(() => setTick(value => value + 1), 500);
  }, []);
  useEffect(() => () => clearTimeout(bumpTimer.current), []);
  useEffect(() => {
    let socket;
    try {
      const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      socket = new WebSocket(`${protocol}//${window.location.host}/api/ws`);
    } catch {
      return undefined;
    }
    socket.onmessage = event => {
      try {
        const message = JSON.parse(event.data);
        const evt = message.event || message;
        if (evt.type === 'job_status' || evt.type === 'run_status') bump();
      } catch {
        // Ignore malformed frames.
      }
    };
    return () => socket.close();
  }, [bump]);

  const environmentNames = useMemo(
    () => (board ? board.environments.map(name => String(name)) : []),
    [board],
  );

  const visibleRows = useMemo(() => {
    if (!board) return [];
    const rows = board.rows.map(row => {
      const cells = Array.isArray(field(row, 'cells', 'Cells')) ? field(row, 'cells', 'Cells') : [];
      // Keep every column aligned: hidden cells render as empty placeholders.
      const displayCells = cells.map(cell => ({cell, display: pickDisplayCandidate(cell, shownStates, displayPreference)}));
      return {row, displayCells};
    }).filter(entry => entry.displayCells.some(slot => slot.display !== null));
    return filterItems(rows, query, [
      entry => pipelineName(field(entry.row, 'pipeline', 'Pipeline')),
      entry => pipelineDescription(field(entry.row, 'pipeline', 'Pipeline')),
      entry => Object.entries(pipelineLabels(field(entry.row, 'pipeline', 'Pipeline'))).flatMap(([key, value]) => [key, value, `${key}=${value}`]),
    ]);
  }, [board, query, shownStates, displayPreference]);

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">WORKSPACE / OVERVIEW</div>
          <h1>Pipeline overview</h1>
          <p className="subtitle">What release is deployed or running in each environment.</p>
        </div>
        <div className="heading-actions">
          <Button leadingVisual={SyncIcon} onClick={() => setTick(value => value + 1)} disabled={status === 'loading'}>
            Refresh
          </Button>
        </div>
      </div>
      {status === 'ready' && (
        <div className="overview-controls">
          <ListSearch query={query} onQueryChange={setQuery} />
          <div className="overview-dropdowns">
            <label className="overview-control-label" htmlFor="overview-show-states">
              Show states
              <SelectPicker
                id="overview-show-states"
                multiple
                value={shownStates}
                onChange={event => setShownStates(Array.isArray(event.target.value) ? event.target.value : [])}
                options={STATE_FILTERS}
                placeholder="No states selected"
              />
            </label>
            <label className="overview-control-label" htmlFor="overview-display-preference">
              Display
              <SelectPicker
                id="overview-display-preference"
                value={displayPreference}
                onChange={event => setDisplayPreference(event.target.value)}
                options={DISPLAY_PRIORITY.map(state => ({
                  value: state,
                  label: state === 'deployed' ? 'Current' : state.charAt(0).toUpperCase() + state.slice(1),
                }))}
              />
            </label>
          </div>
        </div>
      )}
      {status === 'loading' && <div className="message">Loading overview…</div>}
      {status === 'error' && (
        <div className="message error"><strong>Unable to load the overview.</strong><span>{error}</span></div>
      )}
      {status === 'ready' && environmentNames.length === 0 && (
        <div className="message empty"><strong>No environments yet</strong><span>Create an environment to see deployments here.</span></div>
      )}
      {status === 'ready' && environmentNames.length > 0 && visibleRows.length === 0 && (
        <div className="message empty"><strong>No pipelines match</strong><span>Try a different search or state filter.</span></div>
      )}
      {status === 'ready' && visibleRows.length > 0 && (
        <div className="overview-table-wrap">
          <table className="overview-table">
            <thead>
              <tr>
                <th scope="col">Pipeline</th>
                {environmentNames.map(envName => (
                  <th key={envName} scope="col">{envName}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {visibleRows.map(({row, displayCells}) => {
                const pipeline = field(row, 'pipeline', 'Pipeline');
                const id = String(pipelineId(pipeline) ?? '');
                return (
                  <tr key={id}>
                    <th scope="row">
                      <a
                        href={`/pipelines/${encodeURIComponent(id)}`}
                        onClick={event => {
                          if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                          event.preventDefault();
                          navigate({page: 'pipelines', view: 'view', id: String(id)});
                        }}
                      >
                        {pipelineName(pipeline) || `Pipeline ${id}`}
                      </a>
                    </th>
                    {displayCells.map(({cell, display}) => {
                      if (!display) {
                        return <td key={field(cell, 'environment', 'Environment')} className="overview-cell overview-cell-hidden" />;
                      }
                      const label = CELL_LABELS[display.state] || '—';
                      const releaseName = display.run
                        ? (field(display.run, 'release_name', 'ReleaseName') || `Run ${field(display.run, 'id', 'Id')}`)
                        : null;
                      // Times come from the JOB in this environment, not
                      // the run: a run can classify as deployed here while
                      // still gated elsewhere (run finished_at unset).
                      // In-flight states (running/gated) show when the job
                      // started; settled states show when it finished,
                      // falling back to the job's start (then the run's
                      // times) when the job has no finish yet.
                      const inFlight = display.state === 'running' || display.state === 'gated';
                      const jobFinishedAt = display.candidate ? field(display.candidate, 'job_finished_at', 'JobFinishedAt') : null;
                      const jobStartedAt = display.candidate ? field(display.candidate, 'job_started_at', 'JobStartedAt') : null;
                      const runFinishedAt = display.run ? field(display.run, 'finished_at', 'FinishedAt') : null;
                      const runStartedAt = display.run ? field(display.run, 'started_at', 'StartedAt') : null;
                      const stamp = inFlight
                        ? (jobStartedAt || runStartedAt)
                        : (jobFinishedAt || jobStartedAt || runFinishedAt || runStartedAt);
                      const stampKind = stamp === jobStartedAt || stamp === runStartedAt ? 'Started' : 'Finished';
                      return (
                        <td key={field(cell, 'environment', 'Environment')} className={`overview-cell overview-cell-${display.state}`}>
                          {display.run ? (
                            <button
                              type="button"
                              className={`overview-tile overview-tile-${display.state}`}
                              title={`${describeTimestamp(stamp, stampKind)} — ${releaseName}`}
                              onClick={() => navigate({
                                page: 'pipelines', view: 'run', id: String(id),
                                runId: String(field(display.run, 'id', 'Id')),
                              })}
                            >
                              <span className="overview-tile-state">{label}</span>
                              <span className="overview-tile-release">{releaseName}</span>
                              <span className="overview-tile-time">{stampKind === 'Finished' ? 'Completed' : 'Started'} {formatRelativeTime(stamp)}</span>
                            </button>
                          ) : (
                            <span className="overview-tile overview-tile-idle overview-tile-static">{label}</span>
                          )}
                        </td>
                      );
                    })}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}
