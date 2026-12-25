import React, {useCallback, useEffect, useRef, useState} from 'react';
import {BaseStyles, Button, ThemeProvider} from '@primer/react';
import {SelectPicker} from '../components/SelectPicker';
import {DashboardIcon, GitBranchIcon, KeyIcon, LockIcon, OrganizationIcon, PackageIcon, PersonIcon, PlusIcon, RocketIcon, ShieldIcon, ShieldLockIcon, SyncIcon, ThreeBarsIcon, XIcon} from '@primer/octicons-react';
import Auth from './Auth';
import CreatePipeline from './CreatePipeline';
import Environments from './Environments';
import Overview from './Overview';
import {ListSearch, filterItems} from '../components/ListControls';
import {PipelineSource} from '../components/PipelineSource';
import Roles, {RoleBindings} from './Roles';
import RunLogs from './RunLogs';
import ServiceAccounts from './ServiceAccounts';
import SourceCredentials from './SourceCredentials';
import Users from './Users';
import {navigate, onRouteChange, parseLocation} from '../lib/router';
import {field} from '../lib/log-utils';
import {pipelineId, pipelineName, pipelineDescription, pipelineDisabled, pipelineLabels, sortedLabelEntries} from '../lib/pipeline';
import PipelineView from './PipelineView';

const THEME_STORAGE_KEY = 'cdrom-ui-color-mode';

function initialColorMode() {
  try {
    const stored = window.localStorage.getItem(THEME_STORAGE_KEY);
    return stored === 'light' || stored === 'dark' ? stored : 'auto';
  } catch {
    return 'auto';
  }
}

export default function App() {
  const [pipelines, setPipelines] = useState([]);
  const [sources, setSources] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  // The pipeline list's filter query: a case-insensitive substring matched
  // against each pipeline's name AND description (client-side — the list is
  // small and already fully loaded).
  const [pipelineQuery, setPipelineQuery] = useState('');
  const [colorMode, setColorMode] = useState(initialColorMode);
  // The route (page / sub-view / expanded pipeline) lives in the URL pathname
  // (clean URLs) so a refresh or a copied URL returns to the same place.
  const [route, setRoute] = useState(() => parseLocation());
  // The mobile nav drawer: the sidebar slides in from the left under a
  // backdrop below the desktop breakpoint; tapping a nav item closes it.
  const [navOpen, setNavOpen] = useState(false);
  // The system info (GET /api/system/info): the pipeline-source refresh policy
  // (the admin gate + the system default), read once on load to decide what
  // the cadence editor may offer. Null while loading / on failure.
  const [systemInfo, setSystemInfo] = useState(null);

  useEffect(() => onRouteChange(setRoute), []);
  // Route changes close the drawer (tap-anywhere navigation included).
  useEffect(() => setNavOpen(false), [route]);
  // Escape closes the drawer; body scroll locks while it is open.
  useEffect(() => {
    if (!navOpen) return undefined;
    const onKeyDown = event => { if (event.key === 'Escape') setNavOpen(false); };
    document.addEventListener('keydown', onKeyDown);
    const previousOverflow = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    return () => {
      document.removeEventListener('keydown', onKeyDown);
      document.body.style.overflow = previousOverflow;
    };
  }, [navOpen]);

  useEffect(() => {
    const controller = new AbortController();
    fetch('/api/system/info', {signal: controller.signal})
      .then(response => (response.ok ? response.json() : null))
      .then(data => setSystemInfo(data))
      .catch(() => {});
    return () => controller.abort();
  }, []);

  useEffect(() => {
    try {
      window.localStorage.setItem(THEME_STORAGE_KEY, colorMode);
    } catch {
      // Storage unavailable (private mode): the choice still applies this session.
    }
  }, [colorMode]);

  useEffect(() => {
    const controller = new AbortController();
    setStatus('loading');
    Promise.all([
      fetch('/api/pipelines', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch('/api/pipeline-sources', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
    ])
      .then(([pipelineList, sourceList]) => {
        if (!Array.isArray(pipelineList) || !Array.isArray(sourceList)) {
          throw new Error('Unexpected response from the API');
        }
        // The pipeline list is always alphabetical by name, case-insensitively
        // (localeCompare with sensitivity: 'base' folds case, so "Beta" sorts
        // between "alpha" and "gamma" rather than before all lowercase names).
        // Sort a copy so the API's order is never mutated in place.
        setPipelines([...pipelineList].sort((a, b) =>
          String(pipelineName(a) ?? '').localeCompare(String(pipelineName(b) ?? ''), undefined, {sensitivity: 'base'})));
        setSources(sourceList);
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
        setStatus('error');
      });
    return () => controller.abort();
  }, [revision]);

  const sourceByPipeline = new Map(
    sources.map(source => [String(field(source, 'pipelineId', 'PipelineId', 'pipeline_id')), source]),
  );

  // The filtered view of the (already alphabetized) pipeline list: the
  // filter only ever REMOVES rows, so the alphabetical order survives. The
  // query matches the name, the description, and any label key or value
  // (F-29) — a label's `key=value` form is searched too, so "team=backend"
  // finds exactly the pipelines carrying that pair.
  const visiblePipelines = filterItems(pipelines, pipelineQuery, [
    pipeline => pipelineName(pipeline),
    pipeline => pipelineDescription(pipeline),
    pipeline => Object.entries(pipelineLabels(pipeline)).flatMap(([key, value]) => [key, value, `${key}=${value}`]),
  ]);

  return (
    <ThemeProvider colorMode={colorMode === 'dark' ? 'night' : colorMode === 'light' ? 'light' : 'auto'}>
      <BaseStyles>
        <div className="app-shell">
          <header className="topbar">
            <button
              type="button"
              className="nav-toggle"
              aria-label={navOpen ? 'Close navigation' : 'Open navigation'}
              aria-expanded={navOpen}
              aria-controls="app-sidebar"
              onClick={() => setNavOpen(open => !open)}
            >
              {navOpen ? <XIcon size={20} /> : <ThreeBarsIcon size={20} />}
            </button>
            <div className="brand"><span className="brand-mark"><PackageIcon size={20} /></span><span>cdrom</span><span className="brand-divider" /><span className="brand-subtitle">Delivery console</span></div>
            <div className="topbar-actions">
              <SelectPicker
                aria-label="Color theme"
                value={colorMode}
                onChange={event => setColorMode(event.target.value)}
                options={[
                  {value: 'auto', label: 'Auto'},
                  {value: 'light', label: 'Light'},
                  {value: 'dark', label: 'Dark'},
                ]}
              />
            </div>
          </header>
          <div className="workspace">
            {navOpen && <div className="nav-backdrop" onClick={() => setNavOpen(false)} />}
            <aside
              id="app-sidebar"
              className={`sidebar${navOpen ? ' nav-open' : ''}`}
              aria-label="Navigation"
            >
              <span className="sidebar-heading">WORKSPACE</span>
              <nav className="nav-list">
                <button
                  type="button"
                  className={route.page === 'pipelines' ? 'nav-item nav-current' : 'nav-item'}
                  aria-current={route.page === 'pipelines' ? 'page' : undefined}
                  onClick={() => navigate({page: 'pipelines'})}
                >
                  <GitBranchIcon size={16} /> Pipelines
                </button>
                <button
                  type="button"
                  className={route.page === 'overview' ? 'nav-item nav-current' : 'nav-item'}
                  aria-current={route.page === 'overview' ? 'page' : undefined}
                  onClick={() => navigate({page: 'overview'})}
                >
                  <DashboardIcon size={16} /> Overview
                </button>
                <button
                  type="button"
                  className={route.page === 'credentials' ? 'nav-item nav-current' : 'nav-item'}
                  aria-current={route.page === 'credentials' ? 'page' : undefined}
                  onClick={() => navigate({page: 'credentials'})}
                >
                  <KeyIcon size={16} /> Source credentials
                </button>
              </nav>
              <span className="sidebar-heading">ADMIN</span>
              <nav className="nav-list">
                <button
                  type="button"
                  className={route.page === 'users' ? 'nav-item nav-current' : 'nav-item'}
                  aria-current={route.page === 'users' ? 'page' : undefined}
                  onClick={() => navigate({page: 'users'})}
                >
                  <PersonIcon size={16} /> Users
                </button>
                <button
                  type="button"
                  className={route.page === 'environments' ? 'nav-item nav-current' : 'nav-item'}
                  aria-current={route.page === 'environments' ? 'page' : undefined}
                  onClick={() => navigate({page: 'environments'})}
                >
                  <RocketIcon size={16} /> Environments
                </button>
                <button
                  type="button"
                  className={route.page === 'roles' ? 'nav-item nav-current' : 'nav-item'}
                  aria-current={route.page === 'roles' ? 'page' : undefined}
                  onClick={() => navigate({page: 'roles'})}
                >
                  <ShieldIcon size={16} /> Roles
                </button>
                <button
                  type="button"
                  className={route.page === 'bindings' ? 'nav-item nav-current' : 'nav-item'}
                  aria-current={route.page === 'bindings' ? 'page' : undefined}
                  onClick={() => navigate({page: 'bindings'})}
                >
                  <ShieldLockIcon size={16} /> Role bindings
                </button>
                <button
                  type="button"
                  className={route.page === 'service-accounts' ? 'nav-item nav-current' : 'nav-item'}
                  aria-current={route.page === 'service-accounts' ? 'page' : undefined}
                  onClick={() => navigate({page: 'service-accounts'})}
                >
                  <OrganizationIcon size={16} /> Service accounts
                </button>
                <button
                  type="button"
                  className={route.page === 'auth' ? 'nav-item nav-current' : 'nav-item'}
                  aria-current={route.page === 'auth' ? 'page' : undefined}
                  onClick={() => navigate({page: 'auth'})}
                >
                  <LockIcon size={16} /> Authentication
                </button>
              </nav>
            </aside>
            <main className="main">
              {route.page === 'overview' ? (
                <Overview />
              ) : route.page === 'credentials' ? (
                <SourceCredentials />
              ) : route.page === 'users' ? (
                <Users systemInfo={systemInfo} />
              ) : route.page === 'environments' ? (
                <Environments />
              ) : route.page === 'roles' ? (
                <Roles />
              ) : route.page === 'bindings' ? (
                <RoleBindings />
              ) : route.page === 'service-accounts' ? (
                <ServiceAccounts systemInfo={systemInfo} />
              ) : route.page === 'auth' ? (
                <Auth systemInfo={systemInfo} />
              ) : route.view === 'new' ? (
                <CreatePipeline
                  onCancel={() => navigate({page: 'pipelines'})}
                  onCreated={pipeline => {
                    navigate({page: 'pipelines'});
                    setRevision(value => value + 1);
                  }}
                />
              ) : route.view === 'view' ? (
                <PipelineView
                  id={route.id}
                  tab={route.tab}
                  pipelines={pipelines}
                  sourceByPipeline={sourceByPipeline}
                  systemInfo={systemInfo}
                  onChange={() => setRevision(value => value + 1)}
                  onBack={() => navigate({page: 'pipelines'})}
                />
              ) : route.view === 'run' ? (
                <RunLogs
                  pipelineId={route.id}
                  runId={route.runId}
                  job={route.job}
                  step={route.step}
                  onBack={() => navigate({page: 'pipelines', view: 'view', id: route.id})}
                />
              ) : (
              <>
              <div className="page-heading">
                <div><div className="eyebrow">WORKSPACE / PIPELINES</div><h1>Pipelines</h1><p className="subtitle">Your delivery pipelines, in one place.</p></div>
                <div className="heading-actions">
                  <Button leadingVisual={PlusIcon} onClick={() => navigate({page: 'pipelines', view: 'new'})}>New pipeline</Button>
                  <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
                </div>
              </div>
              <div className="section-heading"><h2>All pipelines</h2>{status === 'ready' && <span className="count">{visiblePipelines.length}{pipelineQuery.trim() ? ` of ${pipelines.length}` : ''}</span>}</div>
              {status === 'ready' && (
                <div className="pipeline-filter">
                  <ListSearch query={pipelineQuery} onQueryChange={setPipelineQuery} />
                </div>
              )}
              <section className="pipeline-list" aria-live="polite">
                {status === 'loading' && <div className="message">Loading pipelines...</div>}
                {status === 'error' && <div className="message error"><strong>Unable to load pipelines.</strong><span>{error}</span></div>}
                {status === 'ready' && pipelines.length === 0 && <div className="message empty"><span className="empty-icon"><GitBranchIcon size={20} /></span><strong>No pipelines yet</strong><span>Pipelines will appear here when they are created.</span></div>}
                {status === 'ready' && pipelines.length > 0 && visiblePipelines.length === 0 && <div className="message empty"><span className="empty-icon"><GitBranchIcon size={20} /></span><strong>No pipelines match “{pipelineQuery.trim()}”</strong><span>Try a different name, description, or label.</span></div>}
                {status === 'ready' && visiblePipelines.map(pipeline => {
                  const id = pipelineId(pipeline);
                  const labels = sortedLabelEntries(pipelineLabels(pipeline));
                  return (
                    <div className="pipeline-item" key={id}>
                      <div className="pipeline-row row-linked">
                        <span className="pipeline-icon"><GitBranchIcon size={16} /></span>
                        <div>
                          {/* STRETCHED LINK (the card-link pattern, same as
                              the runs rows): the NAME is a real anchor
                              (modifier-clicks / middle-click work), stretched
                              over the WHOLE ROW by ::after — the pointer
                              target is the entire row. Plain left-clicks are
                              intercepted for SPA-speed navigation. */}
                          <a
                            className="stretch-link"
                            href={`/pipelines/${encodeURIComponent(id)}`}
                            onClick={event => {
                              if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                              event.preventDefault();
                              navigate({page: 'pipelines', view: 'view', id: String(id)});
                            }}
                          >
                            <strong>{pipelineName(pipeline)}</strong>
                            {pipelineDisabled(pipeline) && <span className="disabled-badge" title="Disabled — this pipeline starts no new runs">Disabled</span>}
                          </a>
                          {pipelineDescription(pipeline) && <p>{pipelineDescription(pipeline)}</p>}
                          {labels.length > 0 && (
                            <div className="pipeline-labels" aria-label="Labels">
                              {labels.map(([key, value]) => (
                                <span className="label-chip" key={key} title={`${key}=${value}`}>
                                  <span className="label-chip-key">{key}</span>
                                  <span className="label-chip-value">{value}</span>
                                </span>
                              ))}
                            </div>
                          )}
                        </div>
                      </div>
                    </div>
                  );
                })}
              </section>
              </>
              )}
            </main>
          </div>
        </div>
      </BaseStyles>
    </ThemeProvider>
  );
}

// The pipeline VIEW page (/pipelines/<id>): the pipeline's home, organised
// as TABS — Runs (the runs table, the default) and Settings (the pipeline's
// configuration, headed by the Pipeline source section, F-21.5.1). The tab
// is UI state: it SEEDS from the route (the legacy /runs and /source paths
// alias into 'runs' / 'settings') but lives in component state afterwards,
// so switching tabs does not churn the URL (the canonical path is
// /pipelines/<id> for both tabs).
