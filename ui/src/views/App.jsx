import React, {useCallback, useEffect, useRef, useState} from 'react';
import {BaseStyles, Button, ThemeProvider} from '@primer/react';
import {SelectPicker} from '../components/SelectPicker';
import {DashboardIcon, GitBranchIcon, KeyIcon, LockIcon, OrganizationIcon, PackageIcon, PersonIcon, PlusIcon, RocketIcon, ShieldIcon, SyncIcon, ThreeBarsIcon, XIcon} from '@primer/octicons-react';
import Auth from './Auth';
import CreatePipeline from './CreatePipeline';
import Environments from './Environments';
import Login, {AuthCallback} from './Login';
import Overview from './Overview';
import {ListSearch, filterItems} from '../components/ListControls';
import {PipelineSource} from '../components/PipelineSource';
import Roles from './Roles';
import RunLogs from './RunLogs';
import ServiceAccounts from './ServiceAccounts';
import SourceCredentials from './SourceCredentials';
import Users from './Users';
import {navigate, onRouteChange, parseLocation} from '../lib/router';
import {field} from '../lib/log-utils';
import {pipelineId, pipelineName, pipelineDescription, pipelineDisabled, pipelineLabels, sortedLabelEntries} from '../lib/pipeline';
import PipelineView from './PipelineView';
import {apiFetch, beginLogin, clearToken, hasSession, startSessionKeeper} from '../lib/session';
import {usePermissions} from '../lib/permissions';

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
  // Whether the UI holds a live OIDC token (the session). Gates the app
  // shell: unsigned visitors see the login chooser (or an auto-login
  // redirect) instead of the console. Null while undecided (system-info
  // still loading) so the gate never flashes the wrong screen.
  const [signedIn, setSignedIn] = useState(() => hasSession());
  // The discovery documents (GET /api/auth/oidc?list=1), fetched once when
  // auth is enabled and no token is held, to decide auto-login vs chooser.
  const [providers, setProviders] = useState(null);
  // Effective permissions (GET /api/me/permissions): hide nav items and
  // actions the caller cannot use instead of surfacing 403s.
  const permissions = usePermissions();

  useEffect(() => onRouteChange(setRoute), []);
  // Proactive token refresh: keep the access token alive while the tab is
  // open (the keeper is a no-op without a refresh token).
  useEffect(() => startSessionKeeper(), []);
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

  // Fetch the discovery documents once auth is known enabled and no token is
  // held, so the gate can decide auto-login vs chooser. Signed-in visits
  // skip it entirely.
  useEffect(() => {
    if (signedIn || !systemInfo) return undefined;
    const authSeg = field(systemInfo, 'auth', 'Auth');
    if (!authSeg || field(authSeg, 'oidc', 'Oidc') !== true) return undefined;
    const controller = new AbortController();
    fetch('/api/auth/oidc?list=1', {signal: controller.signal})
      .then(response => (response.ok ? response.json() : []))
      .then(data => setProviders(Array.isArray(data) ? data : []))
      .catch(() => setProviders([]));
    return () => controller.abort();
  }, [signedIn, systemInfo]);

  // The auth gate: with OIDC enabled and no live token, exactly one
  // auto_login provider redirects straight to it; otherwise the chooser
  // shows. Runs once providers are known (and re-runs if the token drops).
  useEffect(() => {
    if (signedIn || !systemInfo || providers === null) return;
    const authSeg = field(systemInfo, 'auth', 'Auth');
    if (!authSeg || field(authSeg, 'oidc', 'Oidc') !== true) return;
    if (route.page === 'auth-callback') return;
    const autos = providers.filter(provider => field(provider, 'auto_login', 'AutoLogin', 'autoLogin') === true);
    if (autos.length === 1) {
      beginLogin(autos[0]);
    }
  }, [signedIn, systemInfo, providers, route.page]);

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
      apiFetch('/api/pipelines', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      apiFetch('/api/pipeline-sources', {signal: controller.signal}).then(response => {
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

  // The auth gate: while system-info is loading, hold a blank screen (the
  // gate must not flash the console before it knows auth is on). Once
  // known, OIDC-enabled + no token shows the chooser (or the auto-login
  // redirect, fired above); the callback route exchanges its code first.
  const authSeg = systemInfo ? field(systemInfo, 'auth', 'Auth') : null;
  const oidcEnabled = authSeg ? field(authSeg, 'oidc', 'Oidc') === true : false;
  const userpassEnabled = authSeg ? field(authSeg, 'userpass', 'Userpass') === true : false;
  if (systemInfo === null) {
    return (
      <ThemeProvider colorMode={colorMode === 'dark' ? 'night' : colorMode === 'light' ? 'light' : 'auto'}>
        <BaseStyles>
          <div className="app-shell"><div className="message">Loading...</div></div>
        </BaseStyles>
      </ThemeProvider>
    );
  }
  if (route.page === 'auth-callback') {
    return (
      <ThemeProvider colorMode={colorMode === 'dark' ? 'night' : colorMode === 'light' ? 'light' : 'auto'}>
        <BaseStyles>
          <AuthCallback onSignedIn={returnTo => {
            setSignedIn(hasSession());
            // Full reload onto the remembered destination: the token is
            // stored, so the gate passes and the app boots signed in.
            window.location.assign(typeof returnTo === 'string' && returnTo.startsWith('/') ? returnTo : '/');
          }} />
        </BaseStyles>
      </ThemeProvider>
    );
  }
  if ((oidcEnabled || userpassEnabled) && !signedIn) {
    return (
      <ThemeProvider colorMode={colorMode === 'dark' ? 'night' : colorMode === 'light' ? 'light' : 'auto'}>
        <BaseStyles>
          <Login userpass={userpassEnabled} onSignedIn={returnTo => {
            setSignedIn(hasSession());
            window.location.assign(typeof returnTo === 'string' && returnTo.startsWith('/') ? returnTo : '/');
          }} />
        </BaseStyles>
      </ThemeProvider>
    );
  }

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
              {(oidcEnabled || userpassEnabled) && signedIn && (
                <Button size="small" onClick={() => { clearToken(); setSignedIn(false); }}>
                  Sign out
                </Button>
              )}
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
                {permissions.canAny('pipelines.can-view') && (
                  <button
                    type="button"
                    className={route.page === 'pipelines' ? 'nav-item nav-current' : 'nav-item'}
                    aria-current={route.page === 'pipelines' ? 'page' : undefined}
                    onClick={() => navigate({page: 'pipelines'})}
                  >
                    <GitBranchIcon size={16} /> Pipelines
                  </button>
                )}
                {permissions.canAny('pipelines.can-view') && (
                  <button
                    type="button"
                    className={route.page === 'overview' ? 'nav-item nav-current' : 'nav-item'}
                    aria-current={route.page === 'overview' ? 'page' : undefined}
                    onClick={() => navigate({page: 'overview'})}
                  >
                    <DashboardIcon size={16} /> Overview
                  </button>
                )}
                {permissions.canAny('source-credentials.can-view') && (
                  <button
                    type="button"
                    className={route.page === 'credentials' ? 'nav-item nav-current' : 'nav-item'}
                    aria-current={route.page === 'credentials' ? 'page' : undefined}
                    onClick={() => navigate({page: 'credentials'})}
                  >
                    <KeyIcon size={16} /> Source credentials
                  </button>
                )}
              </nav>
              <span className="sidebar-heading">ADMIN</span>
              <nav className="nav-list">
                {permissions.canAny('users.can-manage') && (
                  <button
                    type="button"
                    className={route.page === 'users' ? 'nav-item nav-current' : 'nav-item'}
                    aria-current={route.page === 'users' ? 'page' : undefined}
                    onClick={() => navigate({page: 'users'})}
                  >
                    <PersonIcon size={16} /> Users
                  </button>
                )}
                {permissions.canAny('environments.can-view') && (
                  <button
                    type="button"
                    className={route.page === 'environments' ? 'nav-item nav-current' : 'nav-item'}
                    aria-current={route.page === 'environments' ? 'page' : undefined}
                    onClick={() => navigate({page: 'environments'})}
                  >
                    <RocketIcon size={16} /> Environments
                  </button>
                )}
                {permissions.canAny('roles.can-manage') && (
                  <button
                    type="button"
                    className={route.page === 'roles' ? 'nav-item nav-current' : 'nav-item'}
                    aria-current={route.page === 'roles' ? 'page' : undefined}
                    onClick={() => navigate({page: 'roles'})}
                  >
                    <ShieldIcon size={16} /> Roles
                  </button>
                )}
                {permissions.canAny('service-accounts.can-view') && (
                  <button
                    type="button"
                    className={route.page === 'service-accounts' ? 'nav-item nav-current' : 'nav-item'}
                    aria-current={route.page === 'service-accounts' ? 'page' : undefined}
                    onClick={() => navigate({page: 'service-accounts'})}
                  >
                    <OrganizationIcon size={16} /> Service accounts
                  </button>
                )}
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
              ) : route.page === 'service-accounts' ? (
                <ServiceAccounts systemInfo={systemInfo} />
              ) : route.page === 'auth' ? (
                <Auth systemInfo={systemInfo} route={route} />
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
                  can={permissions.can}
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
                  can={permissions.can}
                />
              ) : (
              <>
              <div className="page-heading">
                <div><div className="eyebrow">WORKSPACE / PIPELINES</div><h1>Pipelines</h1><p className="subtitle">Your delivery pipelines, in one place.</p></div>
                <div className="heading-actions">
                  {permissions.can('pipelines.can-create') && (
                    <Button leadingVisual={PlusIcon} onClick={() => navigate({page: 'pipelines', view: 'new'})}>New pipeline</Button>
                  )}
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
