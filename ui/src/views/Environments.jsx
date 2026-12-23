import React, {useEffect, useState} from 'react';
import {Banner, Button, Checkbox, TextInput} from '@primer/react';
import {PlusIcon, RocketIcon, SyncIcon, TrashIcon} from '@primer/octicons-react';
import {navigate, onRouteChange, parsePath} from '../lib/router';
import {ListPager, ListSearch, SortableHeader, filterItems, paginate, readStoredPageSize, sortItems, storePageSize} from '../components/ListControls';
import {SelectPicker} from '../components/SelectPicker';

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

function EnvironmentForm({existing, onSaved, onCancel}) {
  const initialEnv = existing && typeof existing === 'object' ? existing : null;
  const [name, setName] = useState(initialEnv ? envName(initialEnv) : '');
  const [description, setDescription] = useState(initialEnv ? envDescription(initialEnv) || '' : '');
  const [targetGroup, setTargetGroup] = useState(initialEnv ? envTargetGroup(initialEnv) || '' : '');
  const [requiresApproval, setRequiresApproval] = useState(initialEnv ? envRequiresApproval(initialEnv) : false);
  const [automation, setAutomation] = useState(initialEnv ? envAutomation(initialEnv) : '');
  const [labelRows, setLabelRows] = useState(() => sortedLabelEntries(initialEnv ? envLabels(initialEnv) : {}).map(([key, value]) => ({key, value})));
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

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
      const response = await fetch(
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
        <Button onClick={onCancel} disabled={submitting}>Cancel</Button>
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
  );
}

export default function Environments() {
  const [environments, setEnvironments] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [deleting, setDeleting] = useState('');
  const [actionError, setActionError] = useState('');
  const [route, setRoute] = useState(() => parsePath(window.location.pathname));
  useEffect(() => onRouteChange(setRoute), []);
  const view = route.view === 'new' ? 'new' : route.view === 'edit' ? route.name : null;

  // Client-side search + pagination over the loaded environment list. The
  // page-size preference is stored so it is reused when returning to the page.
  const [query, setQuery] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(() => readStoredPageSize('environments', 20));
  // The active sort column + direction. Defaults to the first column
  // (Name, ascending) so the list always has a visible sort order.
  const [sort, setSort] = useState({column: 'name', direction: 'asc'});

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
    fetch('/api/environments', {signal: controller.signal}).then(response => {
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

  async function remove(env) {
    const name = envName(env);
    setDeleting(name);
    setActionError('');
    try {
      const response = await fetch(`/api/environments/${encodeURIComponent(name)}`, {method: 'DELETE'});
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setRevision(value => value + 1);
    } catch (reason) {
      setActionError(reason.message);
    } finally {
      setDeleting('');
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
        {status === 'ready' && pagedEnvironments.map(env => {
          const name = envName(env);
          const labels = sortedLabelEntries(envLabels(env));
          return (
            <div className="pipeline-row env-row" key={name}>
              <span className="pipeline-icon"><RocketIcon size={16} /></span>
              <div className="env-cell env-cell-name"><strong>{name}</strong></div>
              <div className="env-cell env-cell-description">{envDescription(env) || <span className="env-cell-empty">—</span>}</div>
              <div className="env-cell env-cell-target-group">{envTargetGroup(env) || <span className="env-cell-empty">—</span>}</div>
              <div className="env-cell env-cell-automation">
                {envAutomation(env) ? <span className="kind-chip">{envAutomation(env)}</span> : <span className="env-cell-empty">—</span>}
              </div>
              <div className="env-cell env-cell-approval">
                {envRequiresApproval(env) ? <span className="kind-chip">requires approval</span> : <span className="env-cell-empty">—</span>}
              </div>
              <div className="source-actions">
                <Button size="small" onClick={() => navigate({page: 'environments', view: 'edit', name})}>Edit</Button>
                <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={deleting === name} onClick={() => remove(env)}>
                  {deleting === name ? 'Removing…' : 'Remove'}
                </Button>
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
