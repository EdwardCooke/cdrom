import React, {useCallback, useEffect, useMemo, useRef, useState} from 'react';
import {Button} from '@primer/react';
import {SyncIcon} from '@primer/octicons-react';
import {navigate} from '../lib/router';
import {ListSearch, filterItems} from '../components/ListControls';
import {field} from '../lib/log-utils';
import {pipelineId, pipelineName, pipelineDescription, pipelineLabels} from '../lib/pipeline';

// The OVERVIEW page (/overview): every pipeline × every environment, showing
// what release is DEPLOYED or DEPLOYING to each environment. One aggregated
// request (GET /api/overview) returns the whole board: the environment
// columns plus, per pipeline, one pre-classified cell per column. A cell is
// classified server-side from the NEWEST run that touched the environment,
// walking backwards until a decisive state:
//   running (2)            → deploying (yellow)
//   gated (8/9/10)         → gated (blue)
//   failed / timed out     → failed (red)
//   succeeded (3)          → deployed (green)
// pending / cancelled / skipped runs are skipped over (an older deployed
// release still stands). No qualifying run → idle ("—").
//
// The MODE selector narrows the board: "Currently" shows every cell (idle
// included); Gated / Failed / Completed show only cells in that state
// (pipelines with no matching cell drop out). The search filter matches
// pipeline name, description, and labels — the same accessors as the
// pipelines list.

const CELL_MODES = [
  {value: 'currently', label: 'Currently'},
  {value: 'gated', label: 'Gated'},
  {value: 'failed', label: 'Failed'},
  {value: 'completed', label: 'Completed'},
];

const CELL_META = {
  deploying: {label: 'deploying', tone: 'running'},
  gated: {label: 'gated', tone: 'gate'},
  failed: {label: 'failed', tone: 'danger'},
  deployed: {label: 'deployed', tone: 'success'},
  idle: {label: '—', tone: 'muted'},
};

const MODE_STATES = {
  currently: null, // all states
  gated: ['gated'],
  failed: ['failed'],
  completed: ['deployed'],
};

export default function Overview() {
  const [board, setBoard] = useState(null);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [query, setQuery] = useState('');
  const [mode, setMode] = useState('currently');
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
  // deploying cell flips to deployed/gated without a manual refresh.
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
    const allowedStates = MODE_STATES[mode];
    const filtered = board.rows.filter(row => {
      if (allowedStates && !(row.cells || []).some(cell => allowedStates.includes(field(cell, 'state', 'State')))) return false;
      return true;
    });
    return filterItems(filtered, query, [
      row => pipelineName(field(row, 'pipeline', 'Pipeline')),
      row => pipelineDescription(field(row, 'pipeline', 'Pipeline')),
      row => Object.entries(pipelineLabels(field(row, 'pipeline', 'Pipeline'))).flatMap(([key, value]) => [key, value, `${key}=${value}`]),
    ]);
  }, [board, query, mode]);

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">WORKSPACE / OVERVIEW</div>
          <h1>Pipeline overview</h1>
          <p className="subtitle">What release is deployed or deploying to each environment.</p>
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
          <div className="overview-modes" role="tablist" aria-label="State filter">
            {CELL_MODES.map(option => (
              <button
                key={option.value}
                type="button"
                role="tab"
                aria-selected={mode === option.value}
                className={`overview-mode${mode === option.value ? ' active' : ''}`}
                onClick={() => setMode(option.value)}
              >
                {option.label}
              </button>
            ))}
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
              {visibleRows.map(row => {
                const pipeline = field(row, 'pipeline', 'Pipeline');
                const id = String(pipelineId(pipeline) ?? '');
                const cells = Array.isArray(field(row, 'cells', 'Cells')) ? field(row, 'cells', 'Cells') : [];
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
                    {cells.map(cell => {
                      const state = field(cell, 'state', 'State');
                      const meta = CELL_META[state] || CELL_META.idle;
                      const run = field(cell, 'run', 'Run');
                      const releaseName = run
                        ? (field(run, 'release_name', 'ReleaseName') || `Run ${field(run, 'id', 'Id')}`)
                        : null;
                      return (
                        <td key={field(cell, 'environment', 'Environment')} className={`overview-cell overview-cell-${state}`}>
                          {run ? (
                            <button
                              type="button"
                              className="overview-cell-button"
                              onClick={() => navigate({
                                page: 'pipelines', view: 'run', id: String(id),
                                runId: String(field(run, 'id', 'Id')),
                              })}
                            >
                              <span className={`kind-chip job-status-${meta.tone}`}>{meta.label}</span>
                              <span className="overview-release">{releaseName}</span>
                            </button>
                          ) : (
                            <span className={`kind-chip job-status-${meta.tone}`}>{meta.label}</span>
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
