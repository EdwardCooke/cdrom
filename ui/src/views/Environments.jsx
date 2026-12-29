import React, {useEffect, useRef, useState} from 'react';
import {Banner, Button, Checkbox, TextInput} from '@primer/react';
import {PlusIcon, RocketIcon, SyncIcon} from '@primer/octicons-react';
import {navigate, onRouteChange, parsePath} from '../lib/router';
import {ListPager, ListSearch, SortableHeader, filterItems, paginate, readStoredPageSize, sortItems, storePageSize} from '../components/ListControls';
import {SelectPicker} from '../components/SelectPicker';
import EnvironmentDeleteCard from '../components/EnvironmentDeleteCard';
import {apiFetch} from '../lib/session';

// Environments (F-17): named deployment targets carrying the policy that
// governs how work reaches them — an approval gate (requires_approval) and an
// automation policy (automatic / manual). The API surface: GET /api/environments
// (list), POST /api/environments (create), PUT /api/environments/{name}
// (update), DELETE /api/environments/{name} (delete). These require
// environments.can-view / environments.can-manage.

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

const envName = env => field(env, 'name', 'Name');
const envDescription = env => field(env, 'description', 'Description');
const envTargetGroup = env => field(env, 'target_group', 'TargetGroup', 'targetGroup');
const envRequiresApproval = env => field(env, 'requires_approval', 'RequiresApproval', 'requiresApproval') === true;
// Display rank (lower = earlier): the Environments page's drag order, which
// the overview's columns follow. proto3 JSON drops a zero value, so an
// absent position means rank 0 (every row carries a rank now).
const envPosition = env => {
  const position = field(env, 'position', 'Position');
  return typeof position === 'number' && Number.isFinite(position) ? position : 0;
};
// The automation enum arrives as a NUMBER (AUTOMATION_UNSPECIFIED = 0,
// AUTOMATIC = 1, MANUAL = 2); map it back to the API's JSON name.
const AUTOMATION_NAMES = {0: '', 1: 'automatic', 2: 'manual'};
const envAutomation = env => AUTOMATION_NAMES[field(env, 'automation', 'Automation')] ?? '';
const envLabels = env => {
  const labels = field(env, 'labels', 'Labels');
  return labels && typeof labels === 'object' && !Array.isArray(labels) ? labels : {};
};
const sortedLabelEntries = labels => Object.entries(labels).sort(([a], [b]) => a.localeCompare(b, undefined, {sensitivity: 'base'}));

const AUTOMATION_OPTIONS = [
  {value: '', label: 'No policy (job decides)'},
  {value: 'automatic', label: 'Automatic'},
  {value: 'manual', label: 'Manual'},
];

function EnvironmentForm({existing, onSaved, onCancel, onDeleted}) {
  const initialEnv = existing && typeof existing === 'object' ? existing : null;
  const [name, setName] = useState(initialEnv ? envName(initialEnv) : '');
  const [description, setDescription] = useState(initialEnv ? envDescription(initialEnv) || '' : '');
  const [targetGroup, setTargetGroup] = useState(initialEnv ? envTargetGroup(initialEnv) || '' : '');
  const [requiresApproval, setRequiresApproval] = useState(initialEnv ? envRequiresApproval(initialEnv) : false);
  const [automation, setAutomation] = useState(initialEnv ? envAutomation(initialEnv) : '');
  const [labelRows, setLabelRows] = useState(() => sortedLabelEntries(initialEnv ? envLabels(initialEnv) : {}).map(([key, value]) => ({key, value})));
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');
  // The just-deleted state: after a delete, the page stays mounted (the
  // environment is gone from the list, so a re-fetch would unmount it) and
  // shows an Undelete button instead. Navigating away drops the state — the
  // environment stays deleted until restored through the API.
  const [deleted, setDeleted] = useState(null);
  const [restoring, setRestoring] = useState(false);
  const [restoreError, setRestoreError] = useState('');

  async function restoreEnvironment() {
    setRestoring(true);
    setRestoreError('');
    try {
      const response = await apiFetch(`/api/environments/${encodeURIComponent(envName(initialEnv))}/restore`, {method: 'POST'});
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setDeleted(null);
      onSaved(await response.json());
    } catch (reason) {
      setRestoreError(reason.message);
    } finally {
      setRestoring(false);
    }
  }

  if (deleted) {
    return (
      <div className="deleted-pipeline">
        <div className="page-heading">
          <div>
            <div className="eyebrow">ADMIN / ENVIRONMENTS / EDIT</div>
            <h1 className="run-title-unnamed">“{deleted.name}” has been deleted</h1>
            <p className="subtitle">The environment is hidden and pipelines can no longer name it. Its policy, labels, and display position are intact.</p>
          </div>
          <div className="heading-actions">
            <Button onClick={onCancel}>Back</Button>
          </div>
        </div>
        <Banner
          variant="warning"
          title="This environment has been deleted"
          description="Undelete to bring it back exactly as it was. Leaving this page drops the undelete offer — the environment stays deleted until restored through the API."
        />
        <div className="deleted-pipeline-actions">
          <Button variant="primary" disabled={restoring} onClick={restoreEnvironment}>
            {restoring ? 'Restoring…' : 'Undelete'}
          </Button>
          {restoreError && <span className="run-rename-error">{restoreError}</span>}
        </div>
      </div>
    );
  }

  function updateLabelRow(index, patch) {
    setLabelRows(current => current.map((row, i) => (i === index ? {...row, ...patch} : row)));
  }

  async function submit(event) {
    event.preventDefault();
    setError('');
    if (!existing && !name.trim()) {
      setError('A name is required.');
      return;
    }
    const labels = {};
    for (const row of labelRows) {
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
    const body = {
      description: description.trim(),
      target_group: targetGroup.trim(),
      requires_approval: requiresApproval,
      automation,
      labels,
    };
    if (!existing) body.name = name.trim();
    setSubmitting(true);
    try {
      const response = await apiFetch(
        existing ? `/api/environments/${encodeURIComponent(envName(existing))}` : '/api/environments',
        {
          method: existing ? 'PUT' : 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify(body),
        },
      );
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      onSaved(await response.json());
    } catch (reason) {
      setError(reason.message);
      setSubmitting(false);
    }
  }

  return (
    <>
    <form className="create-form" onSubmit={submit}>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / ENVIRONMENTS / {existing ? 'EDIT' : 'NEW'}</div>
          <h1>{existing ? 'Edit environment' : 'New environment'}</h1>
          <p className="subtitle">
            {existing
              ? 'Update the environment’s deployment policy. The name is its identity and cannot change.'
              : 'Create a named deployment target with its approval and automation policy.'}
          </p>
        </div>
        <Button onClick={onCancel} disabled={submitting}>{existing ? 'Back' : 'Cancel'}</Button>
      </div>

      {error && <Banner variant="critical" title={error} onDismiss={() => setError('')}/>}

      <div className="field">
        <label htmlFor="env-name">Name</label>
        <TextInput
          id="env-name"
          value={name}
          onChange={event => setName(event.target.value)}
          placeholder="e.g. prod"
          disabled={Boolean(existing)}
          required={!existing}
        />
        {existing && <span className="field-hint">The name is the environment’s unique identifier.</span>}
      </div>
      <div className="field">
        <label htmlFor="env-description">Description <span className="optional">(optional)</span></label>
        <TextInput
          id="env-description"
          value={description}
          onChange={event => setDescription(event.target.value)}
          placeholder="e.g. Production deployment target"
        />
      </div>
      <div className="field">
        <label htmlFor="env-target-group">Target group <span className="optional">(optional)</span></label>
        <TextInput
          id="env-target-group"
          value={targetGroup}
          onChange={event => setTargetGroup(event.target.value)}
          placeholder="e.g. default"
        />
        <span className="field-hint">The agent group that serves the environment. Leave empty for ephemeral agents.</span>
      </div>
      <div className="field">
        <label htmlFor="env-automation">Automation policy</label>
        <SelectPicker
          id="env-automation"
          value={automation}
          onChange={event => setAutomation(event.target.value)}
          options={AUTOMATION_OPTIONS}
          disabled={submitting}
        />
        <span className="field-hint">Automatic proceeds on its own; manual holds runs at <em>awaiting proceed</em> until an explicit proceed (a run-level decision, not an approval). No policy defers to each job’s own setting.</span>
      </div>
      <div className="field">
        <label className="field-label">Requires approval</label>
        <label className="role-checkbox">
          <Checkbox checked={requiresApproval} onChange={() => setRequiresApproval(current => !current)} disabled={submitting} />
          Insert an approval gate (a decision by an approver) before jobs targeting this environment are dispatched.
        </label>
        <span className="field-hint">Distinct from manual: with both set, a job waits for a proceed first, then for an approval — two separate decisions.</span>
      </div>

      <div className="field">
        <label className="field-label">Labels</label>
        {labelRows.map((row, index) => (
          <div className="labels-row" key={index}>
            <TextInput
              value={row.key}
              placeholder="key"
              aria-label={`Label ${index + 1} key`}
              disabled={submitting}
              onChange={event => updateLabelRow(index, {key: event.target.value})}
            />
            <span className="labels-row-separator" aria-hidden="true">=</span>
            <TextInput
              value={row.value}
              placeholder="value"
              aria-label={`Label ${index + 1} value`}
              disabled={submitting}
              onChange={event => updateLabelRow(index, {value: event.target.value})}
            />
            <Button
              size="small"
              variant="danger"
              disabled={submitting}
              aria-label={`Remove label ${row.key || index + 1}`}
              onClick={() => setLabelRows(current => current.filter((_, i) => i !== index))}
            >
              Remove
            </Button>
          </div>
        ))}
        <Button size="small" disabled={submitting} onClick={() => setLabelRows(current => [...current, {key: '', value: ''}])}>
          Add label
        </Button>
        <span className="field-hint">Key/value metadata combined onto runs that target this environment.</span>
      </div>

      <div className="form-actions">
        <Button type="submit" variant="primary" disabled={submitting}>
          {submitting ? 'Saving…' : existing ? 'Save environment' : 'Create environment'}
        </Button>
      </div>
    </form>
    {/* The DANGER ZONE, at the bottom like the pipeline settings page: the
        destructive delete lives apart from the routine configuration above.
        Rendered OUTSIDE the form (the delete card carries its own dialog). */}
    {initialEnv && (
      <div className="danger-zone">
        <h2 className="danger-zone-heading">Danger</h2>
        <EnvironmentDeleteCard
          name={envName(initialEnv)}
          onDeleted={info => setDeleted(info)}
        />
      </div>
    )}
    </>
  );
}

export default function Environments() {
  const [environments, setEnvironments] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [actionError, setActionError] = useState('');
  // DRAG ORDER: dragging a row's grip reorders the FULL list optimistically
  // and persists it with one PUT /api/environments/order. While a drag is
  // active, the dragged row floats over its would-be slot (ghost styling);
  // dropping commits the order, escaping cancels it.
  const [dragName, setDragName] = useState(null);
  const [dropIndex, setDropIndex] = useState(-1);
  const [route, setRoute] = useState(() => parsePath(window.location.pathname));
  useEffect(() => onRouteChange(setRoute), []);
  const view = route.view === 'new' ? 'new' : route.view === 'edit' ? route.name : null;

  // Client-side search + pagination over the loaded environment list. The
  // page-size preference is stored so it is reused when returning to the page.
  const [query, setQuery] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(() => readStoredPageSize('environments', 20));
  // The active sort column + direction. Defaults to display POSITION
  // (ascending) — the drag order the overview's columns follow — so the
  // list always shows the order that matters.
  const [sort, setSort] = useState({column: 'position', direction: 'asc'});

  function changeSort(column, direction) {
    setSort({column, direction});
    setPage(1);
  }

  function changePageSize(value) {
    setPageSize(value);
    setPage(1);
    storePageSize('environments', value);
  }

  useEffect(() => {
    const controller = new AbortController();
    setStatus('loading');
    apiFetch('/api/environments', {signal: controller.signal}).then(response => {
      if (!response.ok) throw new Error(`Request failed (${response.status})`);
      return response.json();
    })
      .then(envList => {
        if (!Array.isArray(envList)) throw new Error('Unexpected response from the API');
        setEnvironments(envList);
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
        setStatus('error');
      });
    return () => controller.abort();
  }, [revision]);

  // Commit a drag: move the dragged environment to the drop slot in the FULL
  // list (search/sort/page are display-only — the order is global), then
  // persist the whole ranking in one request. Optimistic: the list updates
  // immediately and a failure snaps it back via the revision refetch.
  async function commitDrag(fromName, toIndex) {
    const current = [...environments];
    const fromIndex = current.findIndex(env => envName(env) === fromName);
    if (fromIndex === -1 || toIndex === fromIndex) return;
    const [moved] = current.splice(fromIndex, 1);
    // toIndex names a row in the ORIGINAL list (drop-before); removing the
    // dragged row shifts every later row left by one.
    const insertAt = fromIndex < toIndex ? toIndex - 1 : toIndex;
    current.splice(Math.max(0, Math.min(insertAt, current.length)), 0, moved);
    setEnvironments(current);
    setActionError('');
    try {
      const response = await apiFetch('/api/environments/order', {
        method: 'PUT',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({names: current.map(envName)}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setEnvironments(await response.json());
    } catch (reason) {
      setActionError(reason.message);
      setRevision(value => value + 1);
    }
  }

  if (view) {
    const existing = view === 'new' ? null : environments.find(env => envName(env) === view) || null;
    return (
      <EnvironmentForm
        existing={existing}
        onSaved={() => {
          navigate({page: 'environments'});
          setRevision(value => value + 1);
        }}
        onCancel={() => navigate({page: 'environments'})}
      />
    );
  }

  // Search across all fields, then sort, then page the result.
  const ENV_SORT_ACCESSORS = {
    // Display position (ties broken by name in the stable sort).
    position: envPosition,
    name: envName,
    description: envDescription,
    target_group: envTargetGroup,
    automation: envAutomation,
    approval: env => (envRequiresApproval(env) ? 'requires approval' : ''),
  };
  const filteredEnvironments = filterItems(environments, query, [
    envName,
    envDescription,
    envTargetGroup,
    env => envAutomation(env),
    env => (envRequiresApproval(env) ? 'requires approval' : ''),
    env => Object.entries(envLabels(env)).flatMap(([key, value]) => [key, value, `${key}=${value}`]),
  ]);
  const sortedEnvironments = sort ? sortItems(filteredEnvironments, ENV_SORT_ACCESSORS[sort.column], sort.direction) : filteredEnvironments;
  const pagedEnvironments = paginate(sortedEnvironments, page, pageSize);

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / ENVIRONMENTS</div>
          <h1>Environments</h1>
          <p className="subtitle">Named deployment targets and their approval and automation policy.</p>
        </div>
        <div className="heading-actions">
          <Button leadingVisual={PlusIcon} onClick={() => navigate({page: 'environments', view: 'new'})}>New environment</Button>
          <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
        </div>
      </div>

      {actionError && <Banner variant="critical" title={actionError} onDismiss={() => setActionError('')}/>}

      <div className="section-heading"><h2>All environments</h2>{status === 'ready' && <span className="count">{environments.length}</span>}</div>

      {status === 'ready' && environments.length > 0 && (
        <div className="list-toolbar">
          <ListSearch query={query} onQueryChange={value => {setQuery(value); setPage(1);}} />
          <span className="env-order-hint">Drag the ⋮ handle to set the display order — the overview’s columns follow it.</span>
          <ListPager
            page={page}
            pageSize={pageSize}
            pageCount={pageSize === 'all' ? 1 : Math.max(1, Math.ceil(filteredEnvironments.length / pageSize))}
            onPageChange={setPage}
            onPageSizeChange={changePageSize}
            total={environments.length}
            filteredTotal={filteredEnvironments.length}
          />
        </div>
      )}

      <section className="pipeline-list" aria-live="polite">
        {status === 'ready' && environments.length > 0 && (
          <div className="list-header-row env-header-row">
            <span className="list-header-spacer" aria-hidden="true" />
            <span className="list-header-spacer env-drag-spacer" aria-hidden="true" />
            <SortableHeader label="Name" column="name" sort={sort} onSort={changeSort} />
            <SortableHeader label="Description" column="description" sort={sort} onSort={changeSort} />
            <SortableHeader label="Target group" column="target_group" sort={sort} onSort={changeSort} />
            <SortableHeader label="Automation" column="automation" sort={sort} onSort={changeSort} />
            <SortableHeader label="Approval" column="approval" sort={sort} onSort={changeSort} />
            <span className="list-header-spacer" aria-hidden="true" />
          </div>
        )}
        {status === 'loading' && <div className="message">Loading environments...</div>}
        {status === 'error' && <div className="message error"><strong>Unable to load environments.</strong><span>{error}</span></div>}
        {status === 'ready' && environments.length === 0 && (
          <div className="message empty">
            <span className="empty-icon"><RocketIcon size={20} /></span>
            <strong>No environments yet</strong>
            <span>Create an environment to define a deployment target.</span>
          </div>
        )}
        {status === 'ready' && environments.length > 0 && filteredEnvironments.length === 0 && (
          <div className="message empty">
            <span className="empty-icon"><RocketIcon size={20} /></span>
            <strong>No matching environments</strong>
            <span>No environments match your search.</span>
          </div>
        )}
        {status === 'ready' && pagedEnvironments.map((env, pageIndex) => {
          const name = envName(env);
          const labels = sortedLabelEntries(envLabels(env));
          // Drop slot in the FULL list: the page's first row maps to the
          // filtered list's start, so a drop lands at the right global rank.
          const globalIndex = (page - 1) * (pageSize === 'all' ? 0 : pageSize) + pageIndex;
          const isDragging = dragName === name;
          const showDropSlot = dragName !== null && !isDragging && dropIndex === globalIndex;
          return (
            <div
              className={`pipeline-row env-row row-linked${isDragging ? ' env-row-dragging' : ''}${showDropSlot ? ' env-row-drop-before' : ''}`}
              key={name}
              draggable={false}
              onDragOver={event => {
                if (!dragName || dragName === name) return;
                event.preventDefault();
                event.dataTransfer.dropEffect = 'move';
                setDropIndex(globalIndex);
              }}
              onDrop={event => {
                event.preventDefault();
                const dragged = dragName;
                setDragName(null);
                setDropIndex(-1);
                if (dragged) void commitDrag(dragged, globalIndex);
              }}
            >
              <span
                className="env-drag-handle"
                draggable
                title="Drag to reorder"
                aria-label={`Drag ${name} to reorder`}
                onDragStart={event => {
                  event.dataTransfer.setData('text/plain', name);
                  event.dataTransfer.effectAllowed = 'move';
                  setDragName(name);
                  setDropIndex(-1);
                }}
                onDragEnd={() => {
                  setDragName(null);
                  setDropIndex(-1);
                }}
              >
                ⋮
              </span>
              <span className="pipeline-icon"><RocketIcon size={16} /></span>
              <div className="env-cell env-cell-name">
                {/* STRETCHED LINK (the pipelines-list pattern): the NAME is a
                    real anchor (modifier-clicks / middle-click work),
                    stretched over the WHOLE ROW by ::after — the pointer
                    target is the entire row. Plain left-clicks are
                    intercepted for SPA-speed navigation. */}
                <a
                  className="stretch-link"
                  href={`/environments/${encodeURIComponent(name)}`}
                  onClick={event => {
                    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                    event.preventDefault();
                    navigate({page: 'environments', view: 'edit', name});
                  }}
                >
                  <strong>{name}</strong>
                </a>
              </div>
              <div className="env-cell env-cell-description">{envDescription(env) || <span className="env-cell-empty">—</span>}</div>
              <div className="env-cell env-cell-target-group">{envTargetGroup(env) || <span className="env-cell-empty">—</span>}</div>
              <div className="env-cell env-cell-automation">
                {envAutomation(env) ? <span className="kind-chip">{envAutomation(env)}</span> : <span className="env-cell-empty">—</span>}
              </div>
              <div className="env-cell env-cell-approval">
                {envRequiresApproval(env) ? <span className="kind-chip">requires approval</span> : <span className="env-cell-empty">—</span>}
              </div>
              {labels.length > 0 && (
                <div className="pipeline-labels env-labels" aria-label="Labels">
                  {labels.map(([key, value]) => (
                    <span className="label-chip" key={key} title={`${key}=${value}`}>
                      <span className="label-chip-key">{key}</span>
                      <span className="label-chip-value">{value}</span>
                    </span>
                  ))}
                </div>
              )}
            </div>
          );
        })}
      </section>

      {status === 'ready' && environments.length > 0 && (
        <div className="list-toolbar list-toolbar-bottom">
          <ListPager
            page={page}
            pageSize={pageSize}
            pageCount={pageSize === 'all' ? 1 : Math.max(1, Math.ceil(filteredEnvironments.length / pageSize))}
            onPageChange={setPage}
            onPageSizeChange={changePageSize}
            total={environments.length}
            filteredTotal={filteredEnvironments.length}
          />
        </div>
      )}
    </>
  );
}
