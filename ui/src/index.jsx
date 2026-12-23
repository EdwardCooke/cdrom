import React, {useCallback, useEffect, useRef, useState} from 'react';
import {createRoot} from 'react-dom/client';
// Primer's design tokens: the component CSS references semantic variables
// (--bgColor-*, --fgColor-*) that these theme files define per color mode.
// Without them the components fall back to their light-mode hex values, which
// is invisible in dark mode. Import both themes so the active one (set by
// ThemeProvider via data-color-mode) resolves.
import '@primer/primitives/dist/css/functional/themes/light.css';
import '@primer/primitives/dist/css/functional/themes/dark.css';
import {BaseStyles, Banner, Button, Dialog, TextInput, Textarea, ThemeProvider, ToggleSwitch, UnderlineNav, VisuallyHidden} from '@primer/react';
import {SelectPicker} from './select-picker';
import {GearIcon, GitBranchIcon, KeyIcon, LockIcon, OrganizationIcon, PackageIcon, PencilIcon, PersonIcon, PlayIcon, PlusIcon, RocketIcon, ShieldIcon, ShieldLockIcon, SyncIcon, TrashIcon} from '@primer/octicons-react';
import Auth from './auth';
import CreatePipeline from './create-pipeline';
import Environments from './environments';
import {ListSearch, SortableHeader, filterItems, sortItems} from './list-controls';
import {PipelineSource} from './pipeline-source';
import Roles, {RoleBindings} from './roles';
import RunLogs from './run-logs';
import ServiceAccounts from './service-accounts';
import SourceCredentials from './source-credentials';
import Users from './users';
import {navigate, onRouteChange, parseLocation} from './router';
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
// Whether the pipeline is disabled: no new runs start (manual, trigger,
// resumption, or rerun) until it is re-enabled. Absent means enabled.
const pipelineDisabled = pipeline => field(pipeline, 'disabled', 'Disabled') === true;
// The pipeline's labels (F-29): a plain object of key/value pairs, or an empty
// object when the pipeline carries none. The API marshals the proto map as
// a JSON object; read either casing.
const pipelineLabels = pipeline => {
  const labels = field(pipeline, 'labels', 'Labels');
  return labels && typeof labels === 'object' && !Array.isArray(labels) ? labels : {};
};
// The label chips for a pipeline, sorted by key so the row reads
// deterministically regardless of the map's iteration order.
const sortedLabelEntries = labels => Object.entries(labels).sort(([a], [b]) => a.localeCompare(b, undefined, {sensitivity: 'base'}));

function App() {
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
              {route.page === 'credentials' ? (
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
function PipelineView({id, tab, pipelines, sourceByPipeline, systemInfo, onChange, onBack}) {
  const pipeline = pipelines.find(candidate => String(pipelineId(candidate)) === String(id));
  const source = sourceByPipeline.get(String(id));
  // The just-deleted state: after a delete, the page stays mounted (the
  // pipeline is gone from the list, so a re-fetch would unmount it) and shows
  // an Undelete button instead. Navigating away drops the state — the
  // pipeline is gone for good until restored through the API.
  const [deleted, setDeleted] = useState(null);
  const [restoring, setRestoring] = useState(false);
  const [restoreError, setRestoreError] = useState('');
  const [activeTab, setActiveTab] = useState(tab === 'settings' ? 'settings' : 'runs');
  // A route change that re-points at ANOTHER pipeline (or re-aliases this
  // one through a legacy path) re-seeds the tab: the seed effect below keys
  // on the route's id + tab.
  useEffect(() => {
    setActiveTab(tab === 'settings' ? 'settings' : 'runs');
  }, [id, tab]);
  // INLINE RENAME of the PIPELINE itself (distinct from the run rename):
  // PATCH /api/pipelines/{id} {"name": ...} — the lightweight door that
  // carries ONLY the new name, so a cosmetic relabel does not churn the
  // pipeline's version history the way a full PUT does.
  const [renamingPipeline, setRenamingPipeline] = useState(false);
  const [pipelineNameDraft, setPipelineNameDraft] = useState('');
  const [savingPipelineName, setSavingPipelineName] = useState(false);
  const [pipelineNameError, setPipelineNameError] = useState('');
  // INLINE DESCRIPTION EDIT, mirroring the rename above: the same PATCH
  // door, carrying ONLY the description (an empty value clears it).
  const [editingDescription, setEditingDescription] = useState(false);
  const [descriptionDraft, setDescriptionDraft] = useState('');
  const [savingDescription, setSavingDescription] = useState(false);
  const [descriptionError, setDescriptionError] = useState('');

  async function submitPipelineRename() {
    const trimmed = pipelineNameDraft.trim();
    if (!trimmed) {
      setPipelineNameError('A name is required.');
      return;
    }
    setSavingPipelineName(true);
    setPipelineNameError('');
    try {
      const response = await fetch(`/api/pipelines/${encodeURIComponent(id)}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({name: trimmed}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setRenamingPipeline(false);
      onChange();
    } catch (reason) {
      setPipelineNameError(reason.message);
    } finally {
      setSavingPipelineName(false);
    }
  }

  async function restorePipeline() {
    setRestoring(true);
    setRestoreError('');
    try {
      const response = await fetch(`/api/pipelines/${encodeURIComponent(id)}/restore`, {method: 'POST'});
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setDeleted(null);
      onChange();
    } catch (reason) {
      setRestoreError(reason.message);
    } finally {
      setRestoring(false);
    }
  }

  async function submitPipelineDescription() {
    setSavingDescription(true);
    setDescriptionError('');
    try {
      const response = await fetch(`/api/pipelines/${encodeURIComponent(id)}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        // An empty description is a legitimate CLEAR (the API distinguishes
        // "present but empty" from "absent" by key presence).
        body: JSON.stringify({description: descriptionDraft.trim()}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setEditingDescription(false);
      onChange();
    } catch (reason) {
      setDescriptionError(reason.message);
    } finally {
      setSavingDescription(false);
    }
  }

  // The just-deleted state: the page stays mounted (the pipeline is gone
  // from the list, so a re-fetch would unmount it) and shows an Undelete
  // button instead of the pipeline's content. Navigating away drops the
  // state — the pipeline is gone for good until restored through the API.
  if (deleted) {
    return (
      <div className="deleted-pipeline">
        <div className="page-heading">
          <div>
            <div className="eyebrow">WORKSPACE / PIPELINES / VIEW</div>
            <h1 className="run-title-unnamed">“{deleted.name}” has been deleted</h1>
            <p className="subtitle">The pipeline is hidden and starts no new runs. Its definitions, runs, and history are intact.</p>
          </div>
          <div className="heading-actions">
            <Button onClick={onBack}>Back</Button>
          </div>
        </div>
        <Banner
          variant="warning"
          title="This pipeline has been deleted"
          description="Undelete to bring it back exactly as it was. Leaving this page drops the undelete offer — the pipeline stays deleted until restored through the API."
        />
        <div className="deleted-pipeline-actions">
          <Button variant="primary" disabled={restoring} onClick={restorePipeline}>
            {restoring ? 'Restoring…' : 'Undelete'}
          </Button>
          {restoreError && <span className="run-rename-error">{restoreError}</span>}
        </div>
      </div>
    );
  }

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">WORKSPACE / PIPELINES / VIEW</div>
          {renamingPipeline ? (
            <div className="run-rename-editor">
              <TextInput
                autoFocus
                value={pipelineNameDraft}
                maxLength={255}
                placeholder="Pipeline name"
                disabled={savingPipelineName}
                aria-label="Pipeline name"
                onChange={event => setPipelineNameDraft(event.target.value)}
                onKeyDown={event => {
                  if (event.key === 'Escape' && !savingPipelineName) setRenamingPipeline(false);
                  if (event.key === 'Enter') {
                    event.preventDefault();
                    submitPipelineRename();
                  }
                }}
              />
              <div className="run-rename-actions">
                <Button size="small" variant="primary" disabled={savingPipelineName} onClick={submitPipelineRename}>
                  {savingPipelineName ? 'Saving…' : 'Save'}
                </Button>
                <Button size="small" disabled={savingPipelineName} onClick={() => setRenamingPipeline(false)}>
                  Cancel
                </Button>
              </div>
              {pipelineNameError && <span className="run-rename-error">{pipelineNameError}</span>}
            </div>
          ) : (
            <h1 className="run-title">
              {pipeline ? pipelineName(pipeline) : `Pipeline ${id}`}
              <Button
                size="small"
                variant="invisible"
                leadingVisual={PencilIcon}
                aria-label="Rename this pipeline"
                title="Rename this pipeline"
                className="run-rename-pencil"
                onClick={() => {
                  setPipelineNameDraft(pipeline ? pipelineName(pipeline) : '');
                  setPipelineNameError('');
                  setRenamingPipeline(true);
                }}
              />
            </h1>
          )}
          {/* The pipeline's DESCRIPTION, under the name: the current text (or
              a muted placeholder when unset — never a bare empty line), with
              the same pencil affordance as the name. */}
          {editingDescription ? (
            <div className="run-rename-editor pipeline-description-editor">
              <Textarea
                autoFocus
                value={descriptionDraft}
                rows={2}
                placeholder="What does this pipeline do?"
                disabled={savingDescription}
                aria-label="Pipeline description"
                onChange={event => setDescriptionDraft(event.target.value)}
                onKeyDown={event => {
                  if (event.key === 'Escape' && !savingDescription) setEditingDescription(false);
                }}
              />
              <div className="run-rename-actions">
                <Button size="small" variant="primary" disabled={savingDescription} onClick={submitPipelineDescription}>
                  {savingDescription ? 'Saving…' : 'Save'}
                </Button>
                <Button size="small" disabled={savingDescription} onClick={() => setEditingDescription(false)}>
                  Cancel
                </Button>
              </div>
              {descriptionError && <span className="run-rename-error">{descriptionError}</span>}
            </div>
          ) : (
            <p className="pipeline-description">
              {pipelineDescription(pipeline) || <span className="pipeline-description-placeholder">No description yet</span>}
              <Button
                size="small"
                variant="invisible"
                leadingVisual={PencilIcon}
                aria-label="Edit this pipeline's description"
                title="Edit this pipeline's description"
                className="run-rename-pencil"
                onClick={() => {
                  setDescriptionDraft(pipeline ? pipelineDescription(pipeline) || '' : '');
                  setDescriptionError('');
                  setEditingDescription(true);
                }}
              />
            </p>
          )}
        </div>
        <div className="heading-actions">
          <Button onClick={onBack}>Back</Button>
        </div>
      </div>
      <UnderlineNav aria-label="Pipeline views">
        <UnderlineNav.Item
          as="button"
          aria-current={activeTab === 'runs' ? 'page' : undefined}
          onClick={() => setActiveTab('runs')}
        >
          <PlayIcon size={16} /> Runs
        </UnderlineNav.Item>
        <UnderlineNav.Item
          as="button"
          aria-current={activeTab === 'settings' ? 'page' : undefined}
          onClick={() => setActiveTab('settings')}
        >
          <GearIcon size={16} /> Settings
        </UnderlineNav.Item>
      </UnderlineNav>
      {activeTab === 'runs' ? (
        <PipelineRuns pipelineId={id} disabled={pipelineDisabled(pipeline)} />
      ) : (
        <div className="pipeline-settings">
          <div className="section-heading settings-section-heading">
            <h2>Labels</h2>
          </div>
          <PipelineLabelsEditor
            pipeline={pipeline}
            onChange={onChange}
          />
          <div className="section-heading settings-section-heading">
            <h2>Pipeline source</h2>
          </div>
          <PipelineSource
            pipelineId={id}
            source={source}
            systemInfo={systemInfo}
            onChange={onChange}
          />
          {/* The DANGER ZONE, at the bottom like GitHub's settings page:
              the destructive-ish controls (disabling / deleting the
              pipeline) live apart from the routine configuration above. */}
          <div className="danger-zone">
            <h2 className="danger-zone-heading">Danger</h2>
            <PipelineEnabledToggle
              pipeline={pipeline}
              onChange={onChange}
            />
            <PipelineDeleteCard
              pipeline={pipeline}
              onDeleted={deletedInfo => setDeleted(deletedInfo)}
            />
          </div>
        </div>
      )}
    </>
  );
}

// The pipeline's DELETE card, in the Settings tab's Danger zone: a
// confirmation dialog requiring the pipeline's NAME to be typed (the name
// is shown in the dialog text so it can be copied and pasted). Deleting is a
// soft-delete: the pipeline disappears from the list and starts no new
// runs, but its definitions, runs, and history stay intact for a restore.
function PipelineDeleteCard({pipeline, onDeleted}) {
  const [dialogOpen, setDialogOpen] = useState(false);
  const [nameDraft, setNameDraft] = useState('');
  const [deleting, setDeleting] = useState(false);
  const [error, setError] = useState('');
  const name = pipelineName(pipeline);

  async function confirmDelete() {
    if (nameDraft.trim() !== name) {
      setError(`Type the pipeline name exactly: “${name}”.`);
      return;
    }
    setDeleting(true);
    setError('');
    try {
      const response = await fetch(`/api/pipelines/${encodeURIComponent(pipelineId(pipeline))}`, {method: 'DELETE'});
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setDialogOpen(false);
      onDeleted(await response.json());
    } catch (reason) {
      setError(reason.message);
    } finally {
      setDeleting(false);
    }
  }

  return (
    <>
      <div className="danger-zone-card">
        <div className="danger-zone-card-body">
          <h3 className="danger-zone-card-title">Delete pipeline</h3>
          <p className="danger-zone-card-text">
            Delete “{name}”. It disappears from the list and starts no new runs. Its definitions, runs, and history are kept and can be restored.
          </p>
        </div>
        <div className="danger-zone-card-action">
          <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={deleting} onClick={() => {setNameDraft(''); setError(''); setDialogOpen(true);}}>
            Delete pipeline
          </Button>
        </div>
      </div>
      {dialogOpen && (
        <Dialog
          title="Delete pipeline"
          subtitle={`This deletes “${name}”. It disappears from the list and starts no new runs. Its definitions, runs, and history are kept and can be restored.`}
          width="medium"
          onClose={() => setDialogOpen(false)}
          footerButtons={[
            {
              content: 'Cancel',
              buttonType: 'default',
              onClick: () => setDialogOpen(false),
            },
            {
              content: deleting ? 'Deleting…' : 'Delete pipeline',
              buttonType: 'danger',
              disabled: deleting || nameDraft.trim() !== name,
              onClick: confirmDelete,
            },
          ]}
        >
          <Dialog.Body>
            <div className="field">
              <label htmlFor="delete-pipeline-name">Type the pipeline name to confirm</label>
              <TextInput
                id="delete-pipeline-name"
                autoFocus
                value={nameDraft}
                placeholder={name}
                disabled={deleting}
                aria-label="Type the pipeline name to confirm"
                onChange={event => setNameDraft(event.target.value)}
                onKeyDown={event => {
                  if (event.key === 'Enter' && nameDraft.trim() === name) {
                    event.preventDefault();
                    confirmDelete();
                  }
                }}
              />
              {error && <span className="run-rename-error">{error}</span>}
            </div>
          </Dialog.Body>
        </Dialog>
      )}
    </>
  );
}

// The pipeline's ENABLED toggle, in the Settings tab's Danger zone:
// disabling stops the pipeline from starting NEW runs (manual, trigger,
// resumption, or rerun — enforced in the Database service); runs already in
// flight finish normally. Saved through the lightweight PATCH door
// ({"disabled": ...}), so toggling does not churn the pipeline's version
// history.
function PipelineEnabledToggle({pipeline, onChange}) {
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const disabled = pipelineDisabled(pipeline);

  async function setDisabled(next) {
    setSaving(true);
    setError('');
    try {
      const response = await fetch(`/api/pipelines/${encodeURIComponent(pipelineId(pipeline))}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({disabled: next}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      onChange();
    } catch (reason) {
      setError(reason.message);
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className="danger-zone-card">
      <div className="danger-zone-card-body">
        <h3 className="danger-zone-card-title">{disabled ? 'Pipeline is disabled' : 'Disable pipeline'}</h3>
        <p className="danger-zone-card-text">
          {disabled
            ? 'No new runs start until this pipeline is re-enabled. Runs already in flight finish normally.'
            : 'Disabling stops manual, scheduled, webhook, event, resumption, and rerun starts. Runs already in flight finish normally.'}
        </p>
        {error && <span className="run-rename-error">{error}</span>}
      </div>
      <div className="danger-zone-card-action">
        <ToggleSwitch
          id="pipeline-enabled"
          checked={!disabled}
          onChange={setChecked => setDisabled(!setChecked)}
          size="small"
          disabled={saving}
          aria-label="Pipeline enabled"
          buttonLabelOn="Enabled"
          buttonLabelOff="Disabled"
        />
      </div>
    </div>
  );
}

// The pipeline's LABELS editor (F-29), on the Settings tab: a key/value row
// list saved through the lightweight PATCH door ({"labels": {...}} — an
// empty set clears them), so editing labels does not churn the pipeline's
// version history. The draft is seeded from the pipeline's current labels
// whenever the pipeline object changes (a save re-fetches, which re-seeds
// the editor with the stored set). Rows are keyed by their position, so a
// duplicate key is caught at save time rather than silently overwriting.
function PipelineLabelsEditor({pipeline, onChange}) {
  const [rows, setRows] = useState(() => sortedLabelEntries(pipelineLabels(pipeline)).map(([key, value]) => ({key, value})));
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const [saved, setSaved] = useState(false);

  // Re-seed when the pipeline object is replaced (after a save, the parent
  // re-fetches the list and passes the fresh pipeline down). The `saved`
  // confirmation is NOT cleared here — it is cleared only by an edit, so the
  // user actually sees it after a save.
  useEffect(() => {
    setRows(sortedLabelEntries(pipelineLabels(pipeline)).map(([key, value]) => ({key, value})));
  }, [pipeline]);

  function updateRow(index, patch) {
    setRows(current => current.map((row, i) => (i === index ? {...row, ...patch} : row)));
    setSaved(false);
  }

  async function saveLabels() {
    const labels = {};
    for (const row of rows) {
      const key = row.key.trim();
      if (!key) {
        setError('Every label needs a key.');
        return;
      }
      if (key in labels) {
        setError(`Duplicate label key “${key}”.`);
        return;
      }
      labels[key] = row.value.trim();
    }
    setSaving(true);
    setError('');
    try {
      const response = await fetch(`/api/pipelines/${encodeURIComponent(pipelineId(pipeline))}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({labels}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setSaved(true);
      onChange();
    } catch (reason) {
      setError(reason.message);
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className="labels-editor">
      <p className="labels-editor-hint">
        Key/value metadata attached to this pipeline. Labels are combined with the labels of a run's
        other resources (job, environment, agent group, agent) onto the run — they never gate or route work.
      </p>
      {rows.map((row, index) => (
        <div className="labels-row" key={index}>
          <TextInput
            value={row.key}
            placeholder="key"
            aria-label={`Label ${index + 1} key`}
            disabled={saving}
            onChange={event => updateRow(index, {key: event.target.value})}
          />
          <span className="labels-row-separator" aria-hidden="true">=</span>
          <TextInput
            value={row.value}
            placeholder="value"
            aria-label={`Label ${index + 1} value`}
            disabled={saving}
            onChange={event => updateRow(index, {value: event.target.value})}
          />
          <Button
            size="small"
            variant="danger"
            disabled={saving}
            aria-label={`Remove label ${row.key || index + 1}`}
            onClick={() => {
              setRows(current => current.filter((_, i) => i !== index));
              setSaved(false);
            }}
          >
            Remove
          </Button>
        </div>
      ))}
      <div className="labels-editor-actions">
        <Button size="small" disabled={saving} onClick={() => {
          setRows(current => [...current, {key: '', value: ''}]);
          setSaved(false);
        }}>
          Add label
        </Button>
        <Button size="small" variant="primary" disabled={saving} onClick={saveLabels}>
          {saving ? 'Saving…' : 'Save labels'}
        </Button>
        {saved && <span className="labels-editor-saved">Saved</span>}
        {error && <span className="run-rename-error">{error}</span>}
      </div>
      {rows.length === 0 && <p className="labels-editor-empty">No labels yet — add one, or save to clear the set.</p>}
    </div>
  );
}

// The run status enum (mirrors the API's RunStatus). The API marshals the
// proto enum as its NUMBER (encoding/json on a protobuf message), so the
// status arrives as an integer; map it to a label. The names are kept for
// reference (RUN_STATUS_PENDING = 1, etc.). 6 is WAITING_GATE: every
// in-flight job is paused at a gate (approval / manual proceed / parked) —
// the run waits on a DECISION, not on compute. The label stays SHORT (fits
// the status column on one line); the chip's title spells the state out.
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

// Tooltips for the environment chips (the color alone never carries the
// meaning — the title spells the state out for hover AND screen readers).
const ENV_CHIP_TITLES = {
  deployed: 'Deployed — the job completed in this environment.',
  in_flight: 'Rolling out — a job is executing in this environment right now.',
  gated: 'Paused at a gate (approval / manual proceed) — nothing has landed here yet.',
  not_started: 'Not started — the job has not run in this environment.',
};

// Format a protobuf Timestamp for display. The API marshals a Timestamp as
// its {seconds, nanos} object (encoding/json on a protobuf message), so read
// the seconds field; fall back to an ISO string if the shape differs. Returns
// '—' for a missing timestamp.
function formatTimestamp(timestamp) {
  if (!timestamp) return '—';
  const seconds = field(timestamp, 'seconds', 'Seconds');
  if (seconds === undefined) {
    // Not a protobuf Timestamp: try parsing it as a date string.
    const parsed = new Date(timestamp);
    return Number.isNaN(parsed.getTime()) ? '—' : parsed.toLocaleString();
  }
  return new Date(seconds * 1000).toLocaleString();
}

// Humanize a millisecond span as a coarse duration ("42s", "5m 12s", "2h
// 4m", "3d 1h") for the runs table's Duration column. Sub-minute spans keep
// seconds; longer ones drop to the largest two units so the column stays
// narrow and skimmable.
function formatDuration(ms) {
  if (!(ms >= 0)) return '—';
  const seconds = Math.round(ms / 1000);
  if (seconds < 60) return `${seconds}s`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m ${seconds % 60}s`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ${minutes % 60}m`;
  const days = Math.floor(hours / 24);
  return `${days}d ${hours % 24}h`;
}

// The RUNS tab of the pipeline VIEW page (/pipelines/<id>): the pipeline's
// runs as a TABLE — the same list grammar the admin pages use (sortable
// header row, stretch-link rows, status chips) — one row per run with its
// state, environments, created / started / finished times and duration.
// Clicking a row opens the run's LOGS page (/pipelines/<id>/runs/<runId>).
// The "Create release" button kicks off a run of the pipeline's current
// version (POST /api/pipelines/{id}/runs).
//
// LIVENESS: the shared event bus (GET /api/ws) pushes job_status /
// run_status events as jobs advance through environments and runs change
// state; any event that could alter this tab's picture bumps a debounce
// timer that re-fetches ONCE per burst, so the status chips, environment
// chips, and deployment cards advance WITHOUT a manual refresh. The socket
// is opportunistic: if it fails, the tab still works (manual Refresh).
function PipelineRuns({pipelineId, disabled}) {
  const [runs, setRuns] = useState([]);
  const [versions, setVersions] = useState([]);
  const [jobs, setJobs] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [releasing, setReleasing] = useState(false);
  const [releaseError, setReleaseError] = useState('');
  const [releasedRun, setReleasedRun] = useState(null);
  // The release name typed into the panel: the run's free-form human label
  // (shown as the run's title in the list). Trimmed before sending; empty =
  // an unnamed run.
  const [releaseName, setReleaseName] = useState('');
  // Whether the release panel is expanded. Collapsed by default so the
  // common "ship the latest" flow stays one click. Releases ALWAYS execute
  // the pipeline's CURRENT (latest) version — the version picker was
  // deliberately removed; re-executing an old snapshot happens via the API
  // (pipeline_version), not the UI.
  const [releasePanelOpen, setReleasePanelOpen] = useState(false);
  // The active sort column + direction. Defaults to Created descending
  // (newest first) so the list always has a visible sort order; clicking a
  // header toggles it.
  const [sort, setSort] = useState({column: 'created', direction: 'desc'});

  function changeSort(column, direction) {
    setSort({column, direction});
  }

  // True once the FIRST successful load lands: afterwards re-fetches happen
  // invisibly (live events bump `revision`), keeping the rendered list on
  // screen instead of flashing "Loading runs…" on every status change.
  const hasLoaded = useRef(false);

  useEffect(() => {
    const controller = new AbortController();
    if (!hasLoaded.current) setStatus('loading');
    Promise.all([
      fetch(`/api/pipelines/${pipelineId}/runs`, {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch(`/api/pipelines/${pipelineId}/versions`, {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch(`/api/jobs?pipeline_id=${pipelineId}`, {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
    ])
      .then(([runList, versionList, jobList]) => {
        if (!Array.isArray(runList) || !Array.isArray(versionList) || !Array.isArray(jobList)) {
          throw new Error('Unexpected response from the API');
        }
        // Newest first, REGARDLESS of the order the API returned (the list
        // endpoint promises most-recent-first, but sorting here keeps the
        // tab honest even if that promise lapses). Numeric descending by
        // run id; ties keep their original relative order.
        const sortedRuns = [...runList].sort((a, b) => {
          const idA = parseInt(field(a, 'id', 'Id'), 10) || 0;
          const idB = parseInt(field(b, 'id', 'Id'), 10) || 0;
          return idB - idA;
        });
        setRuns(sortedRuns);
        setVersions(versionList);
        setJobs(jobList);
        hasLoaded.current = true;
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        // A FAILED REFRESH keeps the last good data on screen (the next
        // event or the manual Refresh retries); only the INITIAL load's
        // failure surfaces the error state.
        if (!hasLoaded.current) {
          setError(reason.message);
          setStatus('error');
        }
      });
    return () => controller.abort();
  }, [pipelineId, revision]);

  // Debounced bump: any qualifying event schedules ONE re-fetch, however
  // many events land in the same instant (a fan-out job's per-agent reports,
  // a run sweeping several environments at once).
  const bumpTimer = useRef(null);
  const bump = useCallback(() => {
    clearTimeout(bumpTimer.current);
    bumpTimer.current = setTimeout(() => setRevision(value => value + 1), 250);
  }, []);
  useEffect(() => () => clearTimeout(bumpTimer.current), []);

  // The ids this tab KNOWS about (this pipeline's runs + jobs), refreshed
  // after every load: a job_status event naming an UNKNOWN job belongs to
  // another pipeline — skipping it spares this tab everybody else's churn.
  // run_status events bypass the check: they are rare (run-level
  // transitions only) and they are the sole signal that a BRAND-NEW run
  // appeared, whose id this tab cannot know yet.
  const knownIDs = useRef(new Set());
  useEffect(() => {
    const ids = new Set();
    for (const run of runs) ids.add(String(field(run, 'id', 'Id')));
    for (const job of jobs) ids.add(String(field(job, 'id', 'Id')));
    knownIDs.current = ids;
  }, [runs, jobs]);

  // Live updates over the shared event bus (opportunistic: a failed socket
  // leaves the manual Refresh in place). The connection snapshot (sent on
  // connect) carries no `type` and is ignored — the REST loads above own the
  // initial paint.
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
      if (evt.type === 'run_status') {
        bump();
        return;
      }
      if (evt.type === 'job_status' && knownIDs.current.has(String(evt.job_id || ''))) bump();
    };
    return () => socket.close();
  }, [bump]);

  // Kick off a run (a "release"): it ALWAYS executes the pipeline's CURRENT
  // (latest) version — the version picker was deliberately removed, so the
  // body carries no pipeline_version. The run appears in the list once the
  // revision bumps and the list re-fetches.
  async function createRelease() {
    // The release name is REQUIRED (the API refuses a blank with 400): trim
    // and validate here so the user gets immediate feedback instead of a
    // server round trip.
    const trimmedName = releaseName.trim();
    if (!trimmedName) {
      setReleaseError('A release name is required.');
      return;
    }
    setReleasing(true);
    setReleaseError('');
    setReleasedRun(null);
    const body = {trigger: 'manual', release_name: trimmedName};
    try {
      const response = await fetch(`/api/pipelines/${pipelineId}/runs`, {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      const run = await response.json();
      setReleasedRun(run);
      setRevision(value => value + 1);
      // Reset the panel for the next release: clear the name and collapse.
      setReleaseName('');
      setReleasePanelOpen(false);
    } catch (reason) {
      setReleaseError(reason.message);
    } finally {
      setReleasing(false);
    }
  }

  // Map version number -> the environments its jobs target (from the version
  // snapshot's job definitions). A run's environments are looked up by its
  // pipeline_version.
  const environmentsByVersion = new Map();
  for (const version of versions) {
    const versionNumber = field(version, 'version', 'Version');
    const versionJobs = field(version, 'jobs', 'Jobs') || [];
    const environments = versionJobs
      .map(job => field(job, 'environment', 'Environment'))
      .filter(Boolean);
    environmentsByVersion.set(String(versionNumber), environments);
  }

  // Classify each job by its ACTUAL deployment state. The proto enum's
  // NUMERIC order is a TRAP: awaiting_approval (8) and awaiting_proceed (9)
  // compare greater-than-equal-to RUNNING (2), so a naive `status >= 2`
  // painted gated environments as deployed even though NOTHING has landed
  // there yet. Enumerate the states explicitly instead. PARKED (10, F-13.1:
  // the worker evaporated at a gate) counts as GATED — the attempt is paused
  // at the gate, not "not started".
  const JOB_STATE_DEPLOYED = 'deployed';     // the job's work COMPLETED
  const JOB_STATE_IN_FLIGHT = 'in_flight';   // executing right now
  const JOB_STATE_GATED = 'gated';           // paused at a gate (F-13/F-17): not deployed
  const JOB_STATE_NOT_STARTED = 'not_started'; // pending / skipped / unspecifiable
  function classifyJob(state) {
    switch (state) {
      case 3: return JOB_STATE_DEPLOYED;                       // succeeded
      case 2: return JOB_STATE_IN_FLIGHT;                      // running
      case 8:                                                  // awaiting_approval (F-13)
      case 9:                                                  // awaiting_proceed (F-17)
      case 10: return JOB_STATE_GATED;                          // parked at a gate (F-13.1)
      default: return JOB_STATE_NOT_STARTED;                   // pending, skipped, failed, ...
    }
  }

  // Per run, bucket its jobs' environments by deployment state (highest
  // precedence wins: deployed > in flight > gated > not started). The bucket
  // CARRIES the job's finish time: a successful job's `finished_at` is the
  // freshness measure for "last deployed" (a re-run INSIDE an old run must
  // outrank a newer run's stale deploy) — projecting it away here would blind
  // the summary's recency ranking.
  const jobsByRun = new Map();
  for (const job of jobs) {
    const runId = field(job, 'run_id', 'RunId');
    if (!runId) continue;
    const status = field(job, 'status', 'Status');
    const environment = field(job, 'environment', 'Environment');
    if (!jobsByRun.has(runId)) {
      jobsByRun.set(runId, []);
    }
    jobsByRun.get(runId).push({status, environment, finishedAt: field(job, 'finished_at', 'FinishedAt')});
  }

  const PRECEDENCE = {[JOB_STATE_DEPLOYED]: 3, [JOB_STATE_IN_FLIGHT]: 2, [JOB_STATE_GATED]: 1, [JOB_STATE_NOT_STARTED]: 0};
  // Epoch millis of a protobuf Timestamp ({seconds, nanos}); NaN when absent.
  function tsMillis(timestamp) {
    if (!timestamp) return NaN;
    const seconds = field(timestamp, 'seconds', 'Seconds');
    if (seconds === undefined) return NaN;
    const nanos = field(timestamp, 'nanos', 'Nanos') || 0;
    return seconds * 1000 + Math.floor(nanos / 1e6);
  }
  const environmentsByRun = new Map(); // runId -> [{environment, state, deployedAt}]
  for (const [runId, runJobs] of jobsByRun.entries()) {
    const best = new Map(); // environment -> {state, deployedAt}
    for (const runJob of runJobs) {
      const {status, environment} = runJob;
      if (!environment) continue;
      const state = classifyJob(status);
      // A SUCCESSFUL job marks an actual deploy: remember WHEN it finished —
      // the freshness measure for "last deployed" (a re-run INSIDE an old run
      // must outrank a newer run's stale deploy). Earliest finish wins ties
      // within a run (the first arrival establishes the deploy).
      const finishedAt = state === JOB_STATE_DEPLOYED ? tsMillis(runJob.finishedAt) : NaN;
      const current = best.get(environment);
      if (!current || PRECEDENCE[state] > PRECEDENCE[current.state] ||
          (PRECEDENCE[state] === PRECEDENCE[current.state] && state === JOB_STATE_DEPLOYED &&
           !Number.isNaN(finishedAt) && (Number.isNaN(current.deployedAt) || finishedAt < current.deployedAt))) {
        best.set(environment, {state, deployedAt: finishedAt});
      }
    }
    environmentsByRun.set(String(runId), [...best.entries()].map(([environment, info]) => ({environment, state: info.state, deployedAt: info.deployedAt})));
  }

  // Compute the summary: for each environment, the state of the MOST RECENT
  // rollout attempt and the LAST RUN THAT ACTUALLY DEPLOYED there. Ranked by
  // DEPLOY RECENCY (when the successful job finished), NOT by run id: a
  // re-run INSIDE an older run must outrank a newer run's stale deploy —
  // "currently deployed" follows the freshest landing, whoever owns it. A
  // newer run paused at a gate or still rolling out has NOT superseded the
  // live deployment (amber ring = "the live deployment stands; a newer
  // rollout awaits a gate"). Attempts lacking timestamps rank oldest (they
  // lose to any measured deploy). Within one run, states tie-break toward
  // the further-reaching one (deployed > in flight > gated > not started).
  // Versions are deliberately NOT tracked here: the cards show release
  // names, never pipeline versions.
  const environmentSummary = new Map();
  for (const run of runs) {
    const runId = String(field(run, 'id', 'Id'));
    const runNum = parseInt(runId);
    for (const {environment, state, deployedAt} of environmentsByRun.get(runId) || []) {
      const existing = environmentSummary.get(environment) || {};
      const prevRunNum = existing.runId === undefined ? -1 : parseInt(existing.runId);
      const next = {...existing};
      if (prevRunNum === -1 || runNum > prevRunNum ||
          (runNum === prevRunNum && PRECEDENCE[state] > PRECEDENCE[existing.state])) {
        next.runId = runId;
        next.state = state;
      }
      // Pendingness reflects the NEWEST attempt ONLY (judged by the HIGHEST
      // run number seen, NOT iteration order — the runs list arrives
      // newest-FIRST, so a later-visited OLDER run must never re-badge an
      // environment a newer run already resolved): a gated / in-flight job
      // marks the environment pending, but a landed deploy from a HIGHER run
      // CLEARS it — otherwise an old run's parked ghost would badge the card
      // "pending" forever after a newer run fully deployed (seen live: run
      // 18 landed production while runs 15-17 sat parked at its gate).
      const isNewest = runNum > (existing.newestRunNum ?? -1);
      if (isNewest) {
        next.newestRunNum = runNum;
        if (state === JOB_STATE_IN_FLIGHT || state === JOB_STATE_GATED) {
          next.pendingAttempt = true;
        } else if (state === JOB_STATE_DEPLOYED) {
          next.pendingAttempt = false;
        }
      }
      // The LIVE deployment advances only on an actual deploy, ranked by
      // freshness: a newer gated / in-flight / not-started attempt does NOT
      // replace it, and an OLD run's FRESHER re-deploy DOES outrank a newer
      // run's stale one. Its run is remembered so the card can deep-link to
      // it.
      if (state === JOB_STATE_DEPLOYED) {
        const prevAt = existing.deployedAt;
        const fresher = prevAt === undefined
          ? true
          : (!Number.isNaN(deployedAt) && (Number.isNaN(prevAt) || deployedAt > prevAt));
        if (fresher) {
          next.deployedRunId = runNum;
          next.deployedName = field(run, 'release_name', 'ReleaseName') || '';
          next.deployedAt = deployedAt;
        }
      }
      environmentSummary.set(environment, next);
    }
  }

  // Sort accessors for the runs list (one per column header). Numbers sort
  // numerically, strings alphabetically (sortItems' contract); the Created
  // accessor reduces the protobuf Timestamp to epoch millis so dates sort
  // chronologically. Missing values sort last in both directions. The Release
  // accessor sorts by the run's name; unnamed runs ('') cluster together.
  const RUN_SORT_ACCESSORS = {
    release: run => field(run, 'release_name', 'ReleaseName') || '',
    status: run => RUN_STATUS_LABELS[field(run, 'status', 'Status')] || '',
    environments: run => (environmentsByRun.get(String(field(run, 'id', 'Id'))) || [])
      .map(({environment}) => environment).join(', '),
    created: run => {
      const seconds = field(field(run, 'created_at', 'CreatedAt'), 'seconds', 'Seconds');
      return seconds === undefined ? 0 : seconds * 1000;
    },
    duration: run => {
      const start = tsMillis(field(run, 'started_at', 'StartedAt'));
      const finish = tsMillis(field(run, 'finished_at', 'FinishedAt'));
      return Number.isFinite(start) && Number.isFinite(finish) && finish >= start ? finish - start : -1;
    },
  };
  const orderedRuns = sort ? sortItems(runs, RUN_SORT_ACCESSORS[sort.column], sort.direction) : runs;

  return (
    <>
      <div className="section-heading runs-heading">
        <h2>Runs</h2>
        {status === 'ready' && <span className="count">{runs.length}</span>}
        <div className="heading-actions">
          <Button
            leadingVisual={RocketIcon}
            size="small"
            variant="primary"
            onClick={() => setReleasePanelOpen(open => !open)}
            aria-expanded={releasePanelOpen}
            disabled={status === 'loading' || disabled}
            title={disabled ? 'This pipeline is disabled — no new runs start' : undefined}
          >
            Create release
          </Button>
          <Button leadingVisual={SyncIcon} size="small" onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>
            Refresh
          </Button>
        </div>
      </div>
      {/* The release panel: expanding "Create release" reveals the release
          name (the run's free-form human label — the prominent title in the
          runs list). A release ALWAYS ships the pipeline's latest version;
          the version picker was deliberately removed (re-executing an old
          snapshot happens via the API, not the UI). */}
      {releasePanelOpen && (
        <div className="release-panel">
          <div className="field">
            <label htmlFor="release-name">Release name <span className="required">(required)</span></label>
            <TextInput
              id="release-name"
              value={releaseName}
              onChange={event => setReleaseName(event.target.value)}
              placeholder="e.g. Q4-hardening, hotfix-12-19"
              maxLength={255}
              disabled={releasing}
              required
            />
            <span className="field-hint">
              Names this release. Shown as the run&apos;s title. Free-form —
              duplicates are allowed; a name is required for every release.
            </span>
          </div>
          <div className="release-panel-actions">
            <Button
              size="small"
              variant="primary"
              onClick={createRelease}
              disabled={releasing}
            >
              {releasing ? 'Releasing…' : 'Release'}
            </Button>
            <Button size="small" onClick={() => setReleasePanelOpen(false)} disabled={releasing}>
              Cancel
            </Button>
          </div>
        </div>
      )}
      {releaseError && <Banner variant="critical" title={releaseError} onDismiss={() => setReleaseError('')}/>}
      {releasedRun && (
        <Banner variant="success" title={`Release kicked off — ${field(releasedRun, 'release_name', 'ReleaseName')}`}>
          The run is starting; it will appear in the list below.
        </Banner>
      )}
      {status === 'ready' && environmentSummary.size > 0 && (
        <div className="environment-summary">
          <h3>Current deployments</h3>
          <div className="environment-summary-grid">
            {Array.from(environmentSummary.entries()).map(([environment, info]) => {
              // The card shows the RELEASE NAME of the last run that actually
              // deployed here (NOT the pipeline version — a gated /
              // rolling-out successor has not replaced it). Clicking the card
              // jumps to THAT run (the last deployment to this environment).
              const liveName = info.deployedName;
              const linked = info.deployedRunId !== undefined;
              // The dot/ring semantics: the FILL describes the LIVE
              // deployment (green = something has landed here); the RING
              // describes the newest ATTEMPT (amber = a newer rollout is in
              // flight or paused at a gate and has NOT landed yet — the live
              // deployment stands until it does). Green fill + amber ring =
              // "live stands, newer attempt pending".
              const liveOk = linked;
              const pendingAttempt = Boolean(info.pendingAttempt);
              const dotClass = liveOk
                ? (pendingAttempt ? 'environment-dot env-dot-live-pending' : 'environment-dot env-dot-live')
                : 'environment-dot env-dot-none';
              const inner = (
                <>
                  <span className="environment-name">{environment}</span>
                  <span className="environment-version">
                    {linked ? (liveName || 'Unnamed run') : '—'}
                  </span>
                  {/* Shape carries the meaning TOO (filled vs ringed dot), so
                      the palette never stands alone for color-vision
                      deficiencies. */}
                  <span className={dotClass} aria-hidden="true"/>
                  {!linked && (
                    <VisuallyHidden>Nothing deployed here yet.</VisuallyHidden>
                  )}
                </>
              );
              // Card class: the BORDER frames the LIVE deployment (green when
              // something has landed); the pending attempt is hinted by the
              // dot's amber ring, NOT by repainting the whole card amber (an
              // earlier draft did that, which read as "this environment is not
              // deployed" even when a live deployment stood).
              const cardClass = `environment-summary-item ${liveOk ? 'env-state-deployed' : `env-state-${info.state}`}${pendingAttempt && liveOk ? ' env-has_pending_attempt' : ''}`;
              // Tooltip: LEAD with the live deployment (who landed here and
              // when), THEN the newest attempt's fate — the previous wording
              // led with the newest attempt's state ("Not started"), which
              // read as "nothing is deployed" even when a live deployment
              // stood and a newer attempt merely awaited a gate.
              const livePart = linked
                ? `live: ${liveName || 'an unnamed run'}${info.deployedAt ? ` (deployed ${new Date(info.deployedAt).toLocaleTimeString()})` : ''}`
                : 'nothing deployed yet';
              const attemptPhrase = info.state === JOB_STATE_GATED
                ? 'a newer rollout is paused at a gate'
                : info.state === JOB_STATE_IN_FLIGHT
                  ? 'a newer rollout is in flight'
                  : null;
              const cardTitle = `${environment}: ${livePart}${attemptPhrase ? `; ${attemptPhrase}` : ''}`;
              if (!linked) return <div className={cardClass} key={environment} title={cardTitle}>{inner}</div>;
              return (
                <a
                  className={`${cardClass} environment-summary-link`}
                  key={environment}
                  title={cardTitle}
                  href={`/pipelines/${encodeURIComponent(pipelineId)}/runs/${encodeURIComponent(info.deployedRunId)}`}
                  onClick={event => {
                    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                    event.preventDefault();
                    navigate({page: 'pipelines', view: 'run', id: String(pipelineId), runId: String(info.deployedRunId)});
                  }}
                >
                  {inner}
                  <VisuallyHidden>
                    Last deployed by {liveName || 'an unnamed run'} — opens that run.
                  </VisuallyHidden>
                </a>
              );
            })}
          </div>
        </div>
      )}
      <section className="pipeline-list" aria-live="polite">
        {status === 'ready' && runs.length > 0 && (
          <div className="list-header-row run-header-row">
            <span className="list-header-spacer" aria-hidden="true" />
            <SortableHeader label="Release" column="release" sort={sort} onSort={changeSort} />
            <SortableHeader label="Status" column="status" sort={sort} onSort={changeSort} />
            <SortableHeader label="Environments" column="environments" sort={sort} onSort={changeSort} />
            <SortableHeader label="Created" column="created" sort={sort} onSort={changeSort} />
            <SortableHeader label="Duration" column="duration" sort={sort} onSort={changeSort} />
          </div>
        )}
        {status === 'loading' && <div className="message">Loading runs...</div>}
        {status === 'error' && <div className="message error"><strong>Unable to load runs.</strong><span>{error}</span></div>}
        {status === 'ready' && runs.length === 0 && (
          <div className="message empty">
            <span className="empty-icon"><PlayIcon size={20} /></span>
            <strong>No runs yet</strong>
            <span>Trigger a run to see it here.</span>
          </div>
        )}
        {status === 'ready' && orderedRuns.map(run => {
          const runId = field(run, 'id', 'Id');
          // The status arrives as the proto enum's NUMBER (encoding/json on a
          // protobuf message), so key the label map and the CSS class by the
          // number; fall back to the raw value for an unknown status.
          const runStatus = field(run, 'status', 'Status');
          const statusLabel = RUN_STATUS_LABELS[runStatus] || String(runStatus ?? '');
          // The run's PROMINENT title is its release name (the free-form human
          // label set at release time). Unnamed runs fall back to a muted
          // "Unnamed run" (the run's identity stays its id — used for the link
          // and the DOM key, never displayed).
          const releaseName = field(run, 'release_name', 'ReleaseName');
          const title = releaseName || 'Unnamed run';
          // The environments this run's jobs touch, EACH tagged with its
          // deployment state (deployed / in flight / gated / not started) —
          // the chip paints accordingly (green = landed, amber = rolling out
          // or paused at a gate, grey = untouched).
          const environments = environmentsByRun.get(String(runId)) || [];
          // The run's TIMELINE: created (when the run was booked), started
          // (when its first job began), finished (when it reached a terminal
          // state). The DURATION is the run's WALL-CLOCK SPAN (finish −
          // start); a run that never started (pending / gated-before-any-
          // job) shows an em dash rather than a misleading zero.
          const createdAt = field(run, 'created_at', 'CreatedAt');
          const startedAt = field(run, 'started_at', 'StartedAt');
          const finishedAt = field(run, 'finished_at', 'FinishedAt');
          const startMs = tsMillis(startedAt);
          const finishMs = tsMillis(finishedAt);
          const durationMs = Number.isFinite(startMs) && Number.isFinite(finishMs) && finishMs >= startMs
            ? finishMs - startMs
            : null;
          return (
            <div className="pipeline-row run-row row-linked" key={runId}>
              <span className="pipeline-icon"><PlayIcon size={16} /></span>
              {/* STRETCHED LINK (the card-link pattern): the TITLE is a real
                  anchor (real href — middle-click / open-in-new-tab / copy-link
                  all work), stretched over the WHOLE ROW by ::after so the
                  pointer target is the entire row (fat target, easy to hit).
                  Plain left-clicks are intercepted for SPA-speed navigation;
                  modifier-clicks fall through to the browser. Screen readers
                  announce ONE labelled link (the title), not the whole row. */}
              <div className="run-cell run-cell-id">
                <a
                  className="stretch-link"
                  href={`/pipelines/${encodeURIComponent(pipelineId)}/runs/${encodeURIComponent(runId)}`}
                  onClick={event => {
                    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                    event.preventDefault();
                    navigate({page: 'pipelines', view: 'run', id: String(pipelineId), runId: String(runId)});
                  }}
                >
                  <strong className={releaseName ? undefined : 'run-title-unnamed'}>{title}</strong>
                </a>
              </div>
              <div className="run-cell run-cell-status">
                <span
                  className={`kind-chip run-status-${runStatus}`}
                  title={RUN_STATUS_TITLES[runStatus]}
                >
                  {statusLabel}
                </span>
              </div>
              <div className="run-cell run-cell-environments">
                {environments.length > 0 ? (
                  <span className="role-chips">
                    {environments.map(({environment, state}) => (
                      <span className={`role-chip env-chip-${state}`} key={environment} title={ENV_CHIP_TITLES[state]}>{environment}</span>
                    ))}
                  </span>
                ) : <span className="run-cell-empty">—</span>}
              </div>
              <div className="run-cell run-cell-created" title={formatTimestamp(createdAt)}>
                {formatTimestamp(createdAt)}
              </div>
              <div className="run-cell run-cell-duration">
                {durationMs === null
                  ? <span className="run-cell-empty">—</span>
                  : formatDuration(durationMs)}
              </div>
            </div>
          );
        })}
      </section>
    </>
  );
}

createRoot(document.getElementById('root')).render(<App />);