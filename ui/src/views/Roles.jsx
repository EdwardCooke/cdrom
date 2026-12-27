import React, {useEffect, useState} from 'react';
import {Banner, Button, Checkbox, Dialog, TextInput, Textarea} from '@primer/react';
import {SelectPicker} from '../components/SelectPicker';
import {TransferPicker} from '../components/TransferPicker';
import {pipelineId, pipelineName} from '../lib/pipeline';
import {PlusIcon, ShieldIcon, SyncIcon, TrashIcon} from '@primer/octicons-react';
import {navigate, onRouteChange, parsePath} from '../lib/router';
import {ListPager, ListSearch, SortableHeader, filterItems, paginate, readStoredPageSize, sortItems, storePageSize} from '../components/ListControls';
import RoleDeleteCard from '../components/RoleDeleteCard';

// Role management (F-14, RBAC): the role catalog and role bindings. The API
// surface: GET/POST /api/roles, GET/PUT/DELETE /api/roles/{name} (built-in
// roles cannot be edited or deleted; a role's pipeline scope lives on the
// role), GET/POST /api/role-bindings and PUT /api/role-bindings/{id} and
// DELETE /api/role-bindings/{id} (bind a role to a principal). These require
// roles.can-manage / roles.can-assign.

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

const roleName = role => field(role, 'name', 'Name') || '';
const roleDescription = role => field(role, 'description', 'Description') || '';
const roleBuiltIn = role => Boolean(field(role, 'built_in', 'BuiltIn', 'builtIn'));
const rolePermissions = role => field(role, 'permissions', 'Permissions') || [];
const roleIncludes = role => field(role, 'includes', 'Includes') || [];

const bindingId = binding => field(binding, 'id', 'Id');
const bindingPrincipalKind = binding => field(binding, 'principal_kind', 'PrincipalKind', 'principalKind');
const bindingPrincipalId = binding => field(binding, 'principal_id', 'PrincipalId', 'principalId');
const bindingRoleName = binding => field(binding, 'role_name', 'RoleName', 'roleName');
// pipeline_ids arrives as an array (proto repeated int64); tolerate a
// missing/non-array value as unscoped. Scope lives on the ROLE.
const rolePipelineIds = role => {
  const raw = field(role, 'pipeline_ids', 'PipelineIds', 'pipelineIds');
  return Array.isArray(raw) ? raw : [];
};
const bindingOrigin = binding => field(binding, 'origin', 'Origin');

// A friendly label for a permission, derived from its namespaced name
// (e.g. "pipelines.can-view" → "Pipelines · can view").
function permissionLabel(permission) {
  const [area, action] = permission.split('.');
  const areaLabel = area ? area.charAt(0).toUpperCase() + area.slice(1).replace(/-/g, ' ') : permission;
  const actionLabel = action ? action.replace(/^can-/, '').replace(/-/g, ' ') : '';
  return actionLabel ? `${areaLabel} · ${actionLabel}` : areaLabel;
}

function RoleForm({existing, allPermissions, allRoles, allPipelines, onSaved, onCancel}) {
  const initialRole = existing && typeof existing === 'object' ? existing : null;
  const builtIn = initialRole ? roleBuiltIn(initialRole) : false;
  const [name, setName] = useState(initialRole ? roleName(initialRole) : '');
  const [description, setDescription] = useState(initialRole ? roleDescription(initialRole) : '');
  const [permissions, setPermissions] = useState(initialRole ? rolePermissions(initialRole) : []);
  const [includes, setIncludes] = useState(initialRole ? roleIncludes(initialRole) : []);
  // Pipeline scope lives on the ROLE: platform-wide, or a searchable
  // multi-select of pipelines (the same picker the bindings page used).
  const [scopeMode, setScopeMode] = useState(initialRole && rolePipelineIds(initialRole).length > 0 ? 'pipelines' : 'platform');
  const [pipelineIds, setPipelineIds] = useState(initialRole ? rolePipelineIds(initialRole).map(String) : []);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  function toggle(list, setList, value) {
    setList(current => (current.includes(value) ? current.filter(item => item !== value) : [...current, value]));
  }

  async function submit(event) {
    event.preventDefault();
    setError('');
    if (!name.trim()) {
      setError('A role name is required.');
      return;
    }
    const body = {
      name: name.trim(),
      description: description.trim(),
      permissions,
      includes,
      pipeline_ids: scopeMode === 'pipelines' ? pipelineIds.map(Number) : [],
      pipeline_ids_set: true,
    };
    setSubmitting(true);
    try {
      const response = await fetch(
        existing ? `/api/roles/${encodeURIComponent(roleName(existing))}` : '/api/roles',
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
          <div className="eyebrow">ADMIN / ROLES / {existing ? 'EDIT' : 'NEW'}</div>
          <h1>{existing ? 'Edit role' : 'New role'}</h1>
          <p className="subtitle">
            {builtIn
              ? 'Built-in roles cannot be edited. Create a custom role to grant a different set of permissions.'
              : "A role is a named set of permissions; a principal's effective permissions are the union of its roles."}
          </p>
        </div>
        <Button onClick={onCancel} disabled={submitting}>Cancel</Button>
      </div>

      {error && <Banner variant="critical" title={error} onDismiss={() => setError('')}/>}

      <div className="field">
        <label htmlFor="role-name">Name</label>
        <TextInput id="role-name" value={name} onChange={event => setName(event.target.value)} placeholder="e.g. deployer" disabled={builtIn} required/>
        {existing && !builtIn && <span className="field-hint">Renaming re-points every binding and included role that references it.</span>}
        {builtIn && <span className="field-hint">Built-in roles cannot be renamed.</span>}
      </div>

      <div className="field">
        <label htmlFor="role-description">Description <span className="optional">(optional)</span></label>
        <TextInput id="role-description" value={description} onChange={event => setDescription(event.target.value)} placeholder="e.g. Can trigger and cancel runs" disabled={builtIn}/>
      </div>

      <div className="field">
        <label>Permissions</label>
        <div className="permission-grid">
          {allPermissions.map(permission => (
            <label className="permission-checkbox" key={permission} title={permission}>
              <Checkbox
                checked={permissions.includes(permission)}
                onChange={() => toggle(permissions, setPermissions, permission)}
                disabled={builtIn}
              />
              {permissionLabel(permission)}
            </label>
          ))}
        </div>
        <span className="field-hint">{permissions.length} selected. A role that names an unknown permission is rejected.</span>
      </div>

      <div className="field">
        <label>Includes <span className="optional">(composition)</span></label>
        <TransferPicker
          items={allRoles.filter(role => !existing || roleName(role) !== roleName(existing)).map(roleName).filter(Boolean)}
          selected={includes}
          onChange={setIncludes}
          disabled={builtIn}
          search
          headings={{available: 'Available', selected: 'Included'}}
          emptyTexts={{available: 'No roles available', selected: 'No roles included'}}
        />
        <span className="field-hint">Included roles' permissions are inherited by this role (expanded transitively).</span>
      </div>

      <div className="field">
        <label>Pipeline scope</label>
        <div className="scope-options">
          <label className="scope-option">
            <input
              type="radio"
              name="role-scope-mode"
              checked={scopeMode === 'platform'}
              onChange={() => setScopeMode('platform')}
              disabled={builtIn}
            />
            Platform-wide — the role applies on every pipeline
          </label>
          <label className="scope-option">
            <input
              type="radio"
              name="role-scope-mode"
              checked={scopeMode === 'pipelines'}
              onChange={() => setScopeMode('pipelines')}
              disabled={builtIn}
            />
            Specific pipelines — the role applies only on the selected pipelines
          </label>
        </div>
        {scopeMode === 'pipelines' && (
          <>
            <TransferPicker
              items={(allPipelines || []).map(pipeline => String(pipelineId(pipeline))).filter(Boolean)}
              selected={pipelineIds}
              onChange={setPipelineIds}
              disabled={builtIn}
              search
              labels={Object.fromEntries(
                (allPipelines || [])
                  .filter(pipeline => pipelineId(pipeline) !== undefined && pipelineId(pipeline) !== null)
                  .map(pipeline => [String(pipelineId(pipeline)), pipelineName(pipeline) || `pipeline ${pipelineId(pipeline)}`]),
              )}
              headings={{available: 'Available pipelines', selected: 'Allowed pipelines'}}
              emptyTexts={{available: 'No pipelines available', selected: 'No pipelines selected'}}
            />
            <span className="field-hint">
              {pipelineIds.length === 0
                ? 'No pipelines selected — the role grants nothing until at least one pipeline is allowed.'
                : `${pipelineIds.length} pipeline(s) selected.`}{' '}
              Selecting no pipelines is equivalent to platform-wide.
            </span>
          </>
        )}
      </div>

      <div className="form-actions">
        <Button type="submit" variant="primary" disabled={submitting || builtIn}>
          {submitting ? 'Saving…' : existing ? 'Save role' : 'Create role'}
        </Button>
      </div>
    </form>
    {/* The DANGER ZONE, at the bottom like the pipeline settings page: the
        destructive delete lives apart from the routine configuration above.
        Rendered OUTSIDE the form (the delete card carries its own dialog).
        Custom roles only — built-in roles cannot be deleted. */}
    {existing && !builtIn && (
      <div className="danger-zone">
        <h2 className="danger-zone-heading">Danger</h2>
        <RoleDeleteCard
          name={roleName(existing)}
          onDeleted={() => onSaved()}
        />
      </div>
    )}
    </>
  );
}

// The principal's display name for a binding (a user's username, or a
// service account's login/display name), falling back to the raw id.
function principalDisplayName(binding, users, serviceAccounts) {
  const kind = bindingPrincipalKind(binding);
  const id = bindingPrincipalId(binding);
  if (kind === 'user') {
    const user = users.find(candidate => String(field(candidate, 'id', 'Id')) === String(id));
    return user ? userUsername(user) : `user ${id}`;
  }
  const account = serviceAccounts.find(candidate => String(field(candidate, 'id', 'Id')) === String(id));
  if (!account) return `service account ${id}`;
  return field(account, 'login_name', 'loginName') || field(account, 'display_name', 'displayName') || `service account ${id}`;
}

// A one-line summary of a binding ("alice · operator · scoped to alpha, beta")
// for the delete confirmation. The scope is the ROLE's (bindings carry none).
function bindingSummary(binding, users, serviceAccounts, roles, pipelines) {
  const who = principalDisplayName(binding, users, serviceAccounts);
  const roleNameValue = bindingRoleName(binding) || '(no role)';
  const role = roles.find(candidate => roleName(candidate) === roleNameValue);
  const ids = role ? rolePipelineIds(role) : [];
  const scope = ids.length === 0
    ? 'platform-wide'
    : `scoped to ${ids.map(id => {
        const pipeline = pipelines.find(candidate => String(pipelineId(candidate)) === String(id));
        return pipeline ? pipelineName(pipeline) : `pipeline ${id}`;
      }).join(', ')}`;
  return `${who} · ${roleNameValue} · ${scope}`;
}

// The role-bindings page: the grants of roles to principals (users or service
// accounts). Scope lives on the ROLE, not the binding — the list shows the
// bound role's scope. Rows link to the edit page; the create/edit form picks
// a principal and a role; the edit page's Danger section removes the binding
// behind a confirmation.
function RoleBindings() {
  const [bindings, setBindings] = useState([]);
  const [users, setUsers] = useState([]);
  const [serviceAccounts, setServiceAccounts] = useState([]);
  const [roles, setRoles] = useState([]);
  const [pipelines, setPipelines] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [route, setRoute] = useState(() => parsePath(window.location.pathname));
  useEffect(() => onRouteChange(setRoute), []);
  const view = route.view === 'new' ? 'new' : route.view === 'edit' ? route.id : null;
  // Client-side search + sorting over the loaded binding list. The sort
  // defaults to the first column (Principal, ascending).
  const [query, setQuery] = useState('');
  const [sort, setSort] = useState({column: 'principal', direction: 'asc'});

  function changeSort(column, direction) {
    setSort({column, direction});
  }

  useEffect(() => {
    const controller = new AbortController();
    setStatus('loading');
    Promise.all([
      fetch('/api/role-bindings', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      // include_deleted so a binding to a deprovisioned user still resolves to
      // its real username (instead of a bare "user <id>" fallback).
      fetch('/api/users?include_deleted=true', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch('/api/service-accounts?include_deleted=true', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch('/api/roles', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch('/api/pipelines', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
    ])
      .then(([bindingList, userList, accountList, roleList, pipelineList]) => {
        if (!Array.isArray(bindingList) || !Array.isArray(userList) || !Array.isArray(accountList) || !Array.isArray(roleList) || !Array.isArray(pipelineList)) {
          throw new Error('Unexpected response from the API');
        }
        setBindings(bindingList);
        setUsers(userList);
        setServiceAccounts(accountList);
        setRoles(roleList);
        setPipelines(pipelineList);
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
        setStatus('error');
      });
    return () => controller.abort();
  }, [revision]);

  if (view) {
    const existing = view === 'new' ? null : bindings.find(binding => String(bindingId(binding)) === String(view)) || null;
    return (
      <BindingForm
        existing={existing}
        users={users}
        serviceAccounts={serviceAccounts}
        roles={roles}
        onSaved={() => {
          navigate({page: 'bindings'});
          setRevision(value => value + 1);
        }}
        onCancel={() => navigate({page: 'bindings'})}
      />
    );
  }

  // The principal's display name: a user's username, or a service account's
  // login name (falling back to its display name, then the raw id). A
  // tombstoned principal (deprovisioned user / deleted service account) is
  // annotated "(deleted)" so a binding to a gone identity is still readable.
  // The name and the deleted flag are returned separately so the annotation
  // can be rendered as a muted note. The bindings list is searched and sorted
  // on the combined name.
  const principal = binding => {
    const kind = bindingPrincipalKind(binding);
    const id = bindingPrincipalId(binding);
    if (kind === 'user') {
      const user = users.find(candidate => String(field(candidate, 'id', 'Id')) === String(id));
      if (!user) return {name: `user ${id}`, deleted: false};
      return {name: userUsername(user), deleted: Boolean(field(user, 'deleted_at', 'DeletedAt', 'deletedAt'))};
    }
    const account = serviceAccounts.find(candidate => String(field(candidate, 'id', 'Id')) === String(id));
    if (!account) return {name: `service account ${id}`, deleted: false};
    const name = field(account, 'login_name', 'loginName') || field(account, 'display_name', 'displayName') || `service account ${id}`;
    const deleted = Boolean(field(account, 'deleted', 'Deleted')) || Boolean(field(account, 'deleted_at', 'DeletedAt', 'deletedAt'));
    return {name, deleted};
  };
  const principalName = binding => {
    const {name, deleted} = principal(binding);
    return deleted ? `${name} (deleted)` : name;
  };

  const principalKindLabel = binding => (bindingPrincipalKind(binding) === 'service-account' ? 'Service account' : 'User');
  const roleNameLabel = binding => bindingRoleName(binding) || '';
  // Scope lives on the ROLE: resolve the bound role's pipeline scope.
  const scopeLabel = binding => {
    const role = roles.find(candidate => roleName(candidate) === bindingRoleName(binding));
    const ids = role ? rolePipelineIds(role) : [];
    if (ids.length === 0) return 'Platform-wide';
    return `Scoped to ${ids.map(id => {
      const pipeline = pipelines.find(candidate => String(pipelineId(candidate)) === String(id));
      return pipeline ? pipelineName(pipeline) : `pipeline ${id}`;
    }).join(', ')}`;
  };

  // Search across the principal name/kind, role, and scope; then sort by the
  // active column (default: Principal, ascending).
  const BINDING_SORT_ACCESSORS = {
    principal: principalName,
    kind: principalKindLabel,
    role: roleNameLabel,
    scope: scopeLabel,
  };
  const filteredBindings = filterItems(bindings, query, [
    principalName,
    principalKindLabel,
    roleNameLabel,
    scopeLabel,
  ]);
  const sortedBindings = sortItems(filteredBindings, BINDING_SORT_ACCESSORS[sort.column], sort.direction);

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / ROLE BINDINGS</div>
          <h1>Role bindings</h1>
          <p className="subtitle">Grants of roles to principals (users or service accounts), optionally scoped to pipelines.</p>
        </div>
        <div className="heading-actions">
          <Button leadingVisual={PlusIcon} onClick={() => navigate({page: 'bindings', view: 'new'})}>New binding</Button>
          <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
        </div>
      </div>

      <div className="section-heading"><h2>All bindings</h2>{status === 'ready' && <span className="count">{bindings.length}</span>}</div>

      {status === 'ready' && bindings.length > 0 && (
        <div className="list-toolbar">
          <ListSearch query={query} onQueryChange={setQuery} />
        </div>
      )}

      <section className="pipeline-list binding-list" aria-live="polite">
        {status === 'ready' && bindings.length > 0 && (
          <div className="list-header-row">
            <span className="list-header-spacer" aria-hidden="true" />
            <SortableHeader label="Principal" column="principal" sort={sort} onSort={changeSort} />
            <SortableHeader label="Kind" column="kind" sort={sort} onSort={changeSort} />
            <SortableHeader label="Role" column="role" sort={sort} onSort={changeSort} />
            <SortableHeader label="Scope" column="scope" sort={sort} onSort={changeSort} />
            <span className="list-header-spacer" aria-hidden="true" />
          </div>
        )}
        {status === 'loading' && <div className="message">Loading bindings...</div>}
        {status === 'error' && <div className="message error"><strong>Unable to load bindings.</strong><span>{error}</span></div>}
        {status === 'ready' && bindings.length === 0 && (
          <div className="message empty">
            <span className="empty-icon"><ShieldIcon size={20} /></span>
            <strong>No role bindings</strong>
            <span>Bind a role to a user or service account to grant it permissions.</span>
          </div>
        )}
        {status === 'ready' && bindings.length > 0 && filteredBindings.length === 0 && (
          <div className="message empty">
            <span className="empty-icon"><ShieldIcon size={20} /></span>
            <strong>No matching bindings</strong>
            <span>No bindings match your search.</span>
          </div>
        )}
        {status === 'ready' && sortedBindings.map(binding => (
          <div className="pipeline-row binding-row row-linked" key={bindingId(binding)}>
            <span className="pipeline-icon"><ShieldIcon size={16} /></span>
            <div className="binding-cell binding-cell-principal">
              <a
                className="stretch-link"
                href={`/bindings/${encodeURIComponent(String(bindingId(binding)))}`}
                onClick={event => {
                  if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                  event.preventDefault();
                  navigate({page: 'bindings', view: 'edit', id: String(bindingId(binding))});
                }}
              >
                <strong>{principal(binding).name}</strong>
              </a>
              {principal(binding).deleted && <span className="binding-cell-deleted">(deleted)</span>}
            </div>
            <div className="binding-cell binding-cell-kind">{principalKindLabel(binding)}</div>
            <div className="binding-cell binding-cell-role">{roleNameLabel(binding)}</div>
            <div className="binding-cell binding-cell-scope">
              {(() => {
                const role = roles.find(candidate => roleName(candidate) === bindingRoleName(binding));
                const ids = role ? rolePipelineIds(role) : [];
                return ids.length === 0 ? (
                  <span className="kind-chip">platform-wide</span>
                ) : (
                  ids.map(id => {
                    const pipeline = pipelines.find(candidate => String(pipelineId(candidate)) === String(id));
                    return (
                      <span className="kind-chip" key={String(id)}>
                        {pipeline ? pipelineName(pipeline) : `pipeline ${id}`}
                      </span>
                    );
                  })
                );
              })()}
              {bindingOrigin(binding) && bindingOrigin(binding) !== 'manual' && (
                <span className="kind-chip">{bindingOrigin(binding)}</span>
              )}
            </div>
          </div>
        ))}
      </section>
    </>
  );
}

// The binding create/edit form: pick a principal (user or service account),
// a role, and a pipeline scope — platform-wide, or a searchable multi-select
// of pipelines. Editing replaces the binding wholesale; the Danger section
// removes it behind a confirmation.
function BindingForm({existing, users, serviceAccounts, roles, onSaved, onCancel}) {
  const initial = existing && typeof existing === 'object' ? existing : null;
  const [principalKind, setPrincipalKind] = useState(initial ? bindingPrincipalKind(initial) || 'user' : 'user');
  const [principalId, setPrincipalId] = useState(initial ? String(bindingPrincipalId(initial) ?? '') : '');
  const [roleNameValue, setRoleNameValue] = useState(initial ? bindingRoleName(initial) || '' : '');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  // The add-binding form offers only ACTIVE principals (the list fetch includes
  // deleted ones so existing bindings to deprovisioned users still resolve to
  // their real name, but a deleted principal must not be grantable).
  const activeUsers = users.filter(user => !field(user, 'deleted_at', 'DeletedAt', 'deletedAt'));
  const activeServiceAccounts = serviceAccounts.filter(account => !field(account, 'deleted', 'Deleted'));

  // The CURRENT principal of an existing binding stays selectable even when
  // it is deleted (the form is editing it, not granting a fresh one).
  const principalOptions = () => {
    if (principalKind === 'user') {
      const options = activeUsers.map(user => ({
        value: String(field(user, 'id', 'Id')),
        label: userUsername(user),
      }));
      if (initial && principalKind === 'user' && !options.some(option => option.value === principalId)) {
        const current = users.find(candidate => String(field(candidate, 'id', 'Id')) === principalId);
        if (current) options.unshift({value: principalId, label: `${userUsername(current)} (deleted)`});
      }
      return options;
    }
    const options = activeServiceAccounts.map(account => ({
      value: String(field(account, 'id', 'Id')),
      label: field(account, 'login_name', 'loginName') || field(account, 'display_name', 'displayName') || `service account ${field(account, 'id', 'Id')}`,
    }));
    if (initial && principalKind === 'service-account' && !options.some(option => option.value === principalId)) {
      const current = serviceAccounts.find(candidate => String(field(candidate, 'id', 'Id')) === principalId);
      if (current) {
        options.unshift({
          value: principalId,
          label: `${field(current, 'login_name', 'loginName') || field(current, 'display_name', 'displayName') || `service account ${principalId}`} (deleted)`,
        });
      }
    }
    return options;
  };

  // Switching kind clears the principal (ids are not interchangeable).
  function switchKind(kind) {
    setPrincipalKind(kind);
    setPrincipalId('');
  }

  async function submit(event) {
    event.preventDefault();
    setError('');
    if (!principalId || !roleNameValue) {
      setError('Choose a principal and a role.');
      return;
    }
    const body = {
      principal_kind: principalKind,
      principal_id: principalId,
      role_name: roleNameValue,
    };
    setSubmitting(true);
    try {
      const response = await fetch(
        existing ? `/api/role-bindings/${encodeURIComponent(String(bindingId(existing)))}` : '/api/role-bindings',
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
            <div className="eyebrow">ADMIN / ROLE BINDINGS / {existing ? 'EDIT' : 'NEW'}</div>
            <h1>{existing ? 'Edit role binding' : 'New role binding'}</h1>
            <p className="subtitle">
              Bind a role to a user or service account. The role&apos;s pipeline scope (set on the role)
              decides whether the grant applies platform-wide or only on listed pipelines.
            </p>
          </div>
          <Button onClick={onCancel} disabled={submitting}>Cancel</Button>
        </div>

        {error && <Banner variant="critical" title={error} onDismiss={() => setError('')}/>}

        <div className="field">
          <label htmlFor="binding-principal-kind">Principal kind</label>
          <SelectPicker
            id="binding-principal-kind"
            value={principalKind}
            onChange={event => switchKind(event.target.value)}
            options={[
              {value: 'user', label: 'User'},
              {value: 'service-account', label: 'Service account'},
            ]}
          />
        </div>

        <div className="field">
          <label htmlFor="binding-principal">{principalKind === 'user' ? 'User' : 'Service account'}</label>
          <SelectPicker
            id="binding-principal"
            value={principalId}
            onChange={event => setPrincipalId(event.target.value)}
            required
            placeholder={principalKind === 'user' ? 'Choose a user…' : 'Choose a service account…'}
            options={principalOptions()}
          />
        </div>

        <div className="field">
          <label htmlFor="binding-role">Role</label>
          <SelectPicker
            id="binding-role"
            value={roleNameValue}
            onChange={event => setRoleNameValue(event.target.value)}
            required
            placeholder="Choose a role…"
            options={roles.map(role => ({value: roleName(role), label: roleName(role)}))}
          />
        </div>

        <div className="form-actions">
          <Button type="submit" variant="primary" disabled={submitting || !principalId || !roleNameValue}>
            {submitting ? 'Saving…' : existing ? 'Save binding' : 'Create binding'}
          </Button>
        </div>
      </form>
      {/* The DANGER ZONE, at the bottom like the role edit page: the
          destructive remove lives apart from the routine configuration above.
          Edit only — a new binding has nothing to remove yet. */}
      {existing && (
        <div className="danger-zone">
          <h2 className="danger-zone-heading">Danger</h2>
          <BindingDeleteCard
            binding={existing}
            users={users}
            serviceAccounts={serviceAccounts}
            roles={roles}
            pipelines={pipelines}
            onDeleted={() => onSaved()}
          />
        </div>
      )}
    </>
  );
}

// The binding's REMOVE card, in the edit screen's Danger zone: a confirmation
// dialog (just Confirm — no name to type). Removing drops the grant; the
// principal keeps every other binding.
function BindingDeleteCard({binding, users, serviceAccounts, roles, pipelines, onDeleted}) {
  const [dialogOpen, setDialogOpen] = useState(false);
  const [removing, setRemoving] = useState(false);
  const [error, setError] = useState('');

  async function confirmRemove() {
    setRemoving(true);
    setError('');
    try {
      const response = await fetch(`/api/role-bindings/${encodeURIComponent(String(bindingId(binding)))}`, {method: 'DELETE'});
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setDialogOpen(false);
      onDeleted(await response.json());
    } catch (reason) {
      setError(reason.message);
    } finally {
      setRemoving(false);
    }
  }

  return (
    <>
      <div className="danger-zone-card">
        <div className="danger-zone-card-body">
          <h3 className="danger-zone-card-title">Remove binding</h3>
          <p className="danger-zone-card-text">
            Remove “{bindingSummary(binding, users, serviceAccounts, roles, pipelines)}”. The principal keeps every other binding.
          </p>
        </div>
        <div className="danger-zone-card-action">
          <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={removing} onClick={() => {setError(''); setDialogOpen(true);}}>
            Remove binding
          </Button>
        </div>
      </div>
      {dialogOpen && (
        <Dialog
          title="Remove binding"
          subtitle={`Remove “${bindingSummary(binding, users, serviceAccounts, roles, pipelines)}”?`}
          width="medium"
          onClose={() => setDialogOpen(false)}
          footerButtons={[
            {
              content: 'Cancel',
              buttonType: 'default',
              onClick: () => setDialogOpen(false),
            },
            {
              content: removing ? 'Removing…' : 'Remove binding',
              buttonType: 'danger',
              disabled: removing,
              onClick: confirmRemove,
            },
          ]}
        >
          <Dialog.Body>
            {error && <span className="run-rename-error">{error}</span>}
          </Dialog.Body>
        </Dialog>
      )}
    </>
  );
}

// userUsername is shared with the users page; re-declare the small accessor
// here so this module stays self-contained.
const userUsername = user => field(user, 'username', 'Username');

function Roles() {
  const [roles, setRoles] = useState([]);
  const [permissions, setPermissions] = useState([]);
  const [pipelines, setPipelines] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [route, setRoute] = useState(() => parsePath(window.location.pathname));
  useEffect(() => onRouteChange(setRoute), []);
  const view = route.view === 'new' ? 'new' : route.view === 'edit' ? route.name : null;

  // Client-side search + pagination over the loaded role list. The page-size
  // preference is stored so it is reused when returning to the page.
  const [query, setQuery] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(() => readStoredPageSize('roles', 20));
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
    storePageSize('roles', value);
  }

  useEffect(() => {
    const controller = new AbortController();
    setStatus('loading');
    Promise.all([
      fetch('/api/roles', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch('/api/me/permissions', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch('/api/pipelines', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }).catch(() => []),
    ])
      .then(([roleList, permissionSet, pipelineList]) => {
        if (!Array.isArray(roleList)) {
          throw new Error('Unexpected response from the API');
        }
        setRoles(roleList);
        setPipelines(Array.isArray(pipelineList) ? pipelineList : []);
        // The permission catalog: the platform-wide permissions the caller can
        // see (the admin role sees all of them). Used to offer the full set in
        // the role editor.
        setPermissions(Array.isArray(permissionSet?.platform_wide) ? permissionSet.platform_wide : []);
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
        setStatus('error');
      });
    return () => controller.abort();
  }, [revision]);

  if (view) {
    const existing = view === 'new' ? null : roles.find(role => roleName(role) === view) || null;
    return (
      <RoleForm
        existing={existing}
        allPermissions={permissions}
        allRoles={roles}
        allPipelines={pipelines}
        onSaved={() => {
          navigate({page: 'roles'});
          setRevision(value => value + 1);
        }}
        onCancel={() => navigate({page: 'roles'})}
      />
    );
  }

  // Search across all fields, then sort, then page the result.
  const roleScopeLabel = role => {
    const ids = rolePipelineIds(role);
    if (ids.length === 0) return 'Platform-wide';
    return `Scoped to ${ids.map(id => {
      const pipeline = pipelines.find(candidate => String(pipelineId(candidate)) === String(id));
      return pipeline ? pipelineName(pipeline) : `pipeline ${id}`;
    }).join(', ')}`;
  };
  const ROLE_SORT_ACCESSORS = {
    name: roleName,
    description: roleDescription,
    permissions: role => rolePermissions(role).length,
    includes: role => roleIncludes(role).join(', '),
    scope: roleScopeLabel,
  };
  const filteredRoles = filterItems(roles, query, [
    roleName,
    roleDescription,
    role => rolePermissions(role).join(' '),
    role => roleIncludes(role).join(' '),
    roleScopeLabel,
    role => (roleBuiltIn(role) ? 'built-in' : ''),
  ]);
  const sortedRoles = sort ? sortItems(filteredRoles, ROLE_SORT_ACCESSORS[sort.column], sort.direction) : filteredRoles;
  const pagedRoles = paginate(sortedRoles, page, pageSize);

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / ROLES</div>
          <h1>Roles</h1>
          <p className="subtitle">The role catalog: named sets of permissions.</p>
        </div>
        <div className="heading-actions">
          <Button leadingVisual={PlusIcon} onClick={() => navigate({page: 'roles', view: 'new'})}>New role</Button>
          <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
        </div>
      </div>

      <div className="section-heading"><h2>All roles</h2>{status === 'ready' && <span className="count">{roles.length}</span>}</div>

      {status === 'ready' && roles.length > 0 && (
        <div className="list-toolbar">
          <ListSearch query={query} onQueryChange={value => {setQuery(value); setPage(1);}} />
          <ListPager
            page={page}
            pageSize={pageSize}
            pageCount={pageSize === 'all' ? 1 : Math.max(1, Math.ceil(filteredRoles.length / pageSize))}
            onPageChange={setPage}
            onPageSizeChange={changePageSize}
            total={roles.length}
            filteredTotal={filteredRoles.length}
          />
        </div>
      )}

      <section className="pipeline-list role-list" aria-live="polite">
        {status === 'ready' && roles.length > 0 && (
          <div className="list-header-row">
            <span className="list-header-spacer" aria-hidden="true" />
            <SortableHeader label="Name" column="name" sort={sort} onSort={changeSort} />
            <SortableHeader label="Description" column="description" sort={sort} onSort={changeSort} />
            <SortableHeader label="Permissions" column="permissions" sort={sort} onSort={changeSort} />
            <SortableHeader label="Includes" column="includes" sort={sort} onSort={changeSort} />
            <SortableHeader label="Scope" column="scope" sort={sort} onSort={changeSort} />
            <span className="list-header-spacer" aria-hidden="true" />
          </div>
        )}
        {status === 'loading' && <div className="message">Loading roles...</div>}
        {status === 'error' && <div className="message error"><strong>Unable to load roles.</strong><span>{error}</span></div>}
        {status === 'ready' && roles.length > 0 && filteredRoles.length === 0 && (
          <div className="message empty">
            <span className="empty-icon"><ShieldIcon size={20} /></span>
            <strong>No matching roles</strong>
            <span>No roles match your search.</span>
          </div>
        )}
        {status === 'ready' && pagedRoles.map(role => {
          const name = roleName(role);
          const builtIn = roleBuiltIn(role);
          return (
            <div className="pipeline-row role-row row-linked" key={name}>
              <span className="pipeline-icon"><ShieldIcon size={16} /></span>
              <div className="role-cell role-cell-name">
                {/* STRETCHED LINK (the pipelines-list pattern): the NAME is a
                    real anchor (modifier-clicks / middle-click work),
                    stretched over the WHOLE ROW by ::after — the pointer
                    target is the entire row. Plain left-clicks are
                    intercepted for SPA-speed navigation. */}
                <a
                  className="stretch-link"
                  href={`/roles/${encodeURIComponent(name)}`}
                  onClick={event => {
                    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                    event.preventDefault();
                    navigate({page: 'roles', view: 'edit', name});
                  }}
                >
                  <strong>{name}</strong>
                </a>
                {builtIn && <span className="kind-chip">built-in</span>}
              </div>
              <div className="role-cell role-cell-description">{roleDescription(role) || <span className="role-cell-empty">—</span>}</div>
              <div className="role-cell role-cell-permissions"><span className="source-credential">{rolePermissions(role).length} permission(s)</span></div>
              <div className="role-cell role-cell-includes">{roleIncludes(role).length > 0 ? <span className="source-credential">includes: {roleIncludes(role).join(', ')}</span> : <span className="role-cell-empty">—</span>}</div>
              <div className="role-cell role-cell-scope">
                {rolePipelineIds(role).length === 0 ? (
                  <span className="kind-chip">platform-wide</span>
                ) : (
                  rolePipelineIds(role).map(id => {
                    const pipeline = pipelines.find(candidate => String(pipelineId(candidate)) === String(id));
                    return (
                      <span className="kind-chip" key={String(id)}>
                        {pipeline ? pipelineName(pipeline) : `pipeline ${id}`}
                      </span>
                    );
                  })
                )}
              </div>
            </div>
          );
        })}
      </section>

      {status === 'ready' && roles.length > 0 && (
        <div className="list-toolbar list-toolbar-bottom">
          <ListPager
            page={page}
            pageSize={pageSize}
            pageCount={pageSize === 'all' ? 1 : Math.max(1, Math.ceil(filteredRoles.length / pageSize))}
            onPageChange={setPage}
            onPageSizeChange={changePageSize}
            total={roles.length}
            filteredTotal={filteredRoles.length}
          />
        </div>
      )}
    </>
  );
}

export {RoleBindings};
export default Roles;