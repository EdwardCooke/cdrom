import React, {useEffect, useState} from 'react';
import {createRoot} from 'react-dom/client';
// Primer's design tokens: the component CSS references semantic variables
// (--bgColor-*, --fgColor-*) that these theme files define per color mode.
// Without them the components fall back to their light-mode hex values, which
// is invisible in dark mode. Import both themes so the active one (set by
// ThemeProvider via data-color-mode) resolves.
import '@primer/primitives/dist/css/functional/themes/light.css';
import '@primer/primitives/dist/css/functional/themes/dark.css';
import {BaseStyles, Button, Select, ThemeProvider} from '@primer/react';
import {GitBranchIcon, KeyIcon, LockIcon, OrganizationIcon, PackageIcon, PersonIcon, PlusIcon, ShieldIcon, ShieldLockIcon, SyncIcon} from '@primer/octicons-react';
import Auth from './auth';
import CreatePipeline from './create-pipeline';
import {PipelineSource} from './pipeline-source';
import Roles, {RoleBindings} from './roles';
import ServiceAccounts from './service-accounts';
import SourceCredentials from './source-credentials';
import Users from './users';
import {navigate, onRouteChange, parsePath} from './router';
import './styles.css';

const THEME_STORAGE_KEY = 'cdrom-ui-color-mode';

function initialColorMode() {
  try {
    const stored = window.localStorage.getItem(THEME_STORAGE_KEY);
    return stored === 'light' || stored === 'dark' ? stored : 'auto';
  } catch {
    return 'auto';
  }
}

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

const pipelineId = pipeline => field(pipeline, 'id', 'Id');
const pipelineName = pipeline => field(pipeline, 'name', 'Name');
const pipelineDescription = pipeline => field(pipeline, 'description', 'Description');

function App() {
  const [pipelines, setPipelines] = useState([]);
  const [sources, setSources] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [colorMode, setColorMode] = useState(initialColorMode);
  // The route (page / sub-view / expanded pipeline) lives in the URL pathname
  // (clean URLs) so a refresh or a copied URL returns to the same place.
  const [route, setRoute] = useState(() => parsePath(window.location.pathname));
  // The system info (GET /api/system/info): the pipeline-source refresh policy
  // (the admin gate + the system default), read once on load to decide what
  // the cadence editor may offer. Null while loading / on failure.
  const [systemInfo, setSystemInfo] = useState(null);

  useEffect(() => onRouteChange(setRoute), []);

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
        setPipelines(pipelineList);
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

  return (
    <ThemeProvider colorMode={colorMode === 'dark' ? 'night' : colorMode === 'light' ? 'light' : 'auto'}>
      <BaseStyles>
        <div className="app-shell">
          <header className="topbar">
            <div className="brand"><span className="brand-mark"><PackageIcon size={20} /></span><span>cdrom</span><span className="brand-divider" /><span className="brand-subtitle">Delivery console</span></div>
            <div className="topbar-actions">
              <Select
                aria-label="Color theme"
                value={colorMode}
                onChange={event => setColorMode(event.target.value)}
              >
                <option value="auto">Auto</option>
                <option value="light">Light</option>
                <option value="dark">Dark</option>
              </Select>
            </div>
          </header>
          <div className="workspace">
            <aside className="sidebar" aria-label="Navigation">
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
              {route.page === 'credentials' ? (
                <SourceCredentials />
              ) : route.page === 'users' ? (
                <Users systemInfo={systemInfo} />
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
              ) : (
              <>
              <div className="page-heading">
                <div><div className="eyebrow">WORKSPACE / PIPELINES</div><h1>Pipelines</h1><p className="subtitle">Your delivery pipelines, in one place.</p></div>
                <div className="heading-actions">
                  <Button leadingVisual={PlusIcon} onClick={() => navigate({page: 'pipelines', view: 'new'})}>New pipeline</Button>
                  <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
                </div>
              </div>
              <div className="section-heading"><h2>All pipelines</h2>{status === 'ready' && <span className="count">{pipelines.length}</span>}</div>
              <section className="pipeline-list" aria-live="polite">
                {status === 'loading' && <div className="message">Loading pipelines...</div>}
                {status === 'error' && <div className="message error"><strong>Unable to load pipelines.</strong><span>{error}</span></div>}
                {status === 'ready' && pipelines.length === 0 && <div className="message empty"><span className="empty-icon"><GitBranchIcon size={20} /></span><strong>No pipelines yet</strong><span>Pipelines will appear here when they are created.</span></div>}
                {status === 'ready' && pipelines.map(pipeline => {
                  const id = pipelineId(pipeline);
                  const source = sourceByPipeline.get(String(id));
                  const isExpanded = route.expanded === String(id);
                  return (
                    <div className="pipeline-item" key={id}>
                      <div className="pipeline-row">
                        <span className="pipeline-icon"><GitBranchIcon size={16} /></span>
                        <div><strong>{pipelineName(pipeline)}</strong>{pipelineDescription(pipeline) && <p>{pipelineDescription(pipeline)}</p>}</div>
                        <span className="pipeline-id">#{id}</span>
                        <Button
                          size="small"
                          aria-expanded={isExpanded}
                          onClick={() => navigate(isExpanded ? {page: 'pipelines'} : {page: 'pipelines', expanded: String(id)})}
                        >
                          {isExpanded ? 'Hide source' : 'Source'}
                        </Button>
                      </div>
                      {isExpanded && (
                        <PipelineSource
                          pipelineId={id}
                          source={source}
                          systemInfo={systemInfo}
                          onChange={() => setRevision(value => value + 1)}
                        />
                      )}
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

createRoot(document.getElementById('root')).render(<App />);