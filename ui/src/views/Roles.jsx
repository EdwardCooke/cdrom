import React, {useEffect, useState} from 'react';
import {Banner, Button, Checkbox, TextInput, Textarea} from '@primer/react';
import {SelectPicker} from '../components/SelectPicker';
import {PlusIcon, ShieldIcon, SyncIcon, TrashIcon} from '@primer/octicons-react';
import {navigate, onRouteChange, parsePath} from '../lib/router';
import {ListPager, ListSearch, SortableHeader, filterItems, paginate, readStoredPageSize, sortItems, storePageSize} from '../components/ListControls';
import RoleDeleteCard from '../components/RoleDeleteCard';

// Role management (F-14, RBAC): the role catalog and role bindings. The API
// surface: GET/POST /api/roles, GET/PUT/DELETE /api/roles/{name} (built-in
// roles cannot be edited or deleted), GET/POST /api/role-bindings and
// DELETE /api/role-bindings/{id} (bind a role to a principal, optionally
// scoped to a pipeline). These require roles.can-manage / roles.can-assign.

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
const bindingPipelineId = binding => field(binding, 'pipeline_id', 'PipelineId', 'pipelineId');
const bindingOrigin = binding => field(binding, 'origin', 'Origin');

// A friendly label for a permission, derived from its namespaced name
// (e.g. "pipelines.can-view" → "Pipelines · can view").
function permissionLabel(permission) {
  const [area, action] = permission.split('.');
  const areaLabel = area ? area.charAt(0).toUpperCase() + area.slice(1).replace(/-/g, ' ') : permission;
  const actionLabel = action ? action.replace(/^can-/, '').replace(/-/g, ' ') : '';
  return actionLabel ? `${areaLabel} · ${actionLabel}` : areaLabel;
}

// A dual-list transfer control: roles move between an "Available" list and an
// "Included" list via the arrow buttons. Selection is single-item (click a row
// to select it); the arrows move the selected item across. This mirrors the
// classic available/included picker and avoids a long checkbox grid.
function RoleTransfer({roles, included, onChange, disabled}) {
  const [selectedAvailable, setSelectedAvailable] = useState(null);
  const [selectedIncluded, setSelectedIncluded] = useState(null);

  const available = roles.filter(role => !included.includes(role));

  function moveRight() {
    if (!selectedAvailable) return;
    onChange([...included, selectedAvailable]);
    setSelectedAvailable(null);
  }

  function moveLeft() {
    if (!selectedIncluded) return;
    onChange(included.filter(role => role !== selectedIncluded));
    setSelectedIncluded(null);
  }

  return (
    <div className="role-transfer">
      <div className="role-transfer-list">
        <div className="role-transfer-heading">Available</div>
        <div className="role-transfer-options" role="listbox" aria-label="Available roles">
          {available.length === 0 && <div className="role-transfer-empty">No roles available</div>}
          {available.map(role => (
            <button
              type="button"
              key={role}
              role="option"
              aria-selected={selectedAvailable === role}
              className={selectedAvailable === role ? 'role-transfer-option selected' : 'role-transfer-option'}
              disabled={disabled}
              onClick={() => setSelectedAvailable(selectedAvailable === role ? null : role)}
            >
              {role}
            </button>
          ))}
        </div>
      </div>
      <div className="role-transfer-controls">
        <Button size="small" aria-label="Move selected role to included" disabled={disabled || !selectedAvailable} onClick={moveRight}>→</Button>
        <Button size="small" aria-label="Move selected role to available" disabled={disabled || !selectedIncluded} onClick={moveLeft}>←</Button>
      </div>
      <div className="role-transfer-list">
        <div className="role-transfer-heading">Included</div>
        <div className="role-transfer-options" role="listbox" aria-label="Included roles">
          {included.length === 0 && <div className="role-transfer-empty">No roles included</div>}
          {included.map(role => (
            <button
              type="button"
              key={role}
              role="option"
              aria-selected={selectedIncluded === role}
              className={selectedIncluded === role ? 'role-transfer-option selected' : 'role-transfer-option'}
              disabled={disabled}
              onClick={() => setSelectedIncluded(selectedIncluded === role ? null : role)}
            >
              {role}
            </button>
          ))}
        </div>
      </div>
    </div>
  );
}

function RoleForm({existing, allPermissions, allRoles, onSaved, onCancel}) {
  const initialRole = existing && typeof existing === 'object' ? existing : null;
  const builtIn = initialRole ? roleBuiltIn(initialRole) : false;
  const [name, setName] = useState(initialRole ? roleName(initialRole) : '');
  const [description, setDescription] = useState(initialRole ? roleDescription(initialRole) : '');
  const [permissions, setPermissions] = useState(initialRole ? rolePermissions(initialRole) : []);
  const [includes, setIncludes] = useState(initialRole ? roleIncludes(initialRole) : []);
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
        <RoleTransfer
          roles={allRoles.filter(role => !existing || roleName(role) !== roleName(existing)).map(roleName).filter(Boolean)}
          included={includes}
          onChange={setIncludes}
          disabled={builtIn}
        />
        <span className="field-hint">Included roles' permissions are inherited by this role (expanded transitively).</span>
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

// The role-bindings page: the grants of roles to principals (users or service
// accounts), optionally scoped to a pipeline. It fetches the bindings plus the
// users / roles / pipelines needed by the add-binding form.
function RoleBindings() {
  const [bindings, setBindings] = useState([]);
  const [users, setUsers] = useState([]);
  const [serviceAccounts, setServiceAccounts] = useState([]);
  const [roles, setRoles] = useState([]);
  const [pipelines, setPipelines] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [deleting, setDeleting] = useState('');
  const [actionError, setActionError] = useState('');
  // Client-side search + sorting over the loaded binding list. The sort
  // defaults to the first column (Principal, ascending).
  const [query, setQuery] = useState('');
  const [sort, setSort] = useState({column: 'principal', direction: 'asc'});
  // The new-binding form state.
  const [principalKind, setPrincipalKind] = useState('user');
  const [principalId, setPrincipalId] = useState('');
  const [roleNameValue, setRoleNameValue] = useState('');
  const [pipelineId, setPipelineId] = useState('');
  const [adding, setAdding] = useState(false);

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

  async function addBinding(event) {
    event.preventDefault();
    setAdding(true);
    setActionError('');
    try {
      const body = {
        principal_kind: principalKind,
        principal_id: principalId,
        role_name: roleNameValue,
      };
      if (pipelineId) body.pipeline_id = Number(pipelineId);
      const response = await fetch('/api/role-bindings', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setPrincipalId('');
      setRoleNameValue('');
      setPipelineId('');
      setRevision(value => value + 1);
    } catch (reason) {
      setActionError(reason.message);
    } finally {
      setAdding(false);
    }
  }

  async function removeBinding(binding) {
    const id = bindingId(binding);
    setDeleting(String(id));
    setActionError('');
    try {
      const response = await fetch(`/api/role-bindings/${encodeURIComponent(id)}`, {method: 'DELETE'});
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
  const scopeLabel = binding => (bindingPipelineId(binding)
    ? `Pipeline ${bindingPipelineId(binding)}`
    : 'Platform-wide');

  // The add-binding form offers only ACTIVE principals (the list fetch includes
  // deleted ones so existing bindings to deprovisioned users still resolve to
  // their real name, but a deleted principal must not be grantable).
  const activeUsers = users.filter(user => !field(user, 'deleted_at', 'DeletedAt', 'deletedAt'));
  const activeServiceAccounts = serviceAccounts.filter(account => !field(account, 'deleted', 'Deleted'));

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
          <p className="subtitle">Grants of roles to principals (users or service accounts), optionally scoped to a pipeline.</p>
        </div>
        <div className="heading-actions">
          <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
        </div>
      </div>

      {actionError && <Banner variant="critical" title={actionError} onDismiss={() => setActionError('')}/>}

      <div className="section-heading"><h2>All bindings</h2>{status === 'ready' && <span className="count">{bindings.length}</span>}</div>

      {status === 'ready' && bindings.length > 0 && (
        <div className="list-toolbar">
          <ListSearch query={query} onQueryChange={setQuery} />
        </div>
      )}

      <form className="binding-form" onSubmit={addBinding}>
        <SelectPicker
          aria-label="Principal kind"
          value={principalKind}
          onChange={event => setPrincipalKind(event.target.value)}
          options={[
            {value: 'user', label: 'User'},
            {value: 'service-account', label: 'Service account'},
          ]}
        />
        {principalKind === 'user' ? (
          <SelectPicker
            aria-label="User"
            value={principalId}
            onChange={event => setPrincipalId(event.target.value)}
            required
            placeholder="Choose a user…"
            options={activeUsers.map(user => ({
              value: String(field(user, 'id', 'Id')),
              label: userUsername(user),
            }))}
          />
        ) : (
          <SelectPicker
            aria-label="Service account"
            value={principalId}
            onChange={event => setPrincipalId(event.target.value)}
            required
            placeholder="Choose a service account…"
            options={activeServiceAccounts.map(account => ({
              value: String(field(account, 'id', 'Id')),
              label: field(account, 'login_name', 'loginName') || field(account, 'display_name', 'displayName') || `service account ${field(account, 'id', 'Id')}`,
            }))}
          />
        )}
        <SelectPicker
          aria-label="Role"
          value={roleNameValue}
          onChange={event => setRoleNameValue(event.target.value)}
          required
          placeholder="Choose a role…"
          options={roles.map(role => ({value: roleName(role), label: roleName(role)}))}
        />
        <SelectPicker
          aria-label="Pipeline scope"
          value={pipelineId}
          onChange={event => setPipelineId(event.target.value)}
          options={[
            {value: '', label: 'Platform-wide'},
            ...pipelines.map(pipeline => ({
              value: String(field(pipeline, 'id', 'Id')),
              label: field(pipeline, 'name', 'Name'),
            })),
          ]}
        />
        <Button type="submit" variant="primary" size="small" disabled={adding || !principalId || !roleNameValue}>
          {adding ? 'Adding…' : 'Add binding'}
        </Button>
      </form>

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
          <div className="pipeline-row binding-row" key={bindingId(binding)}>
            <span className="pipeline-icon"><ShieldIcon size={16} /></span>
            <div className="binding-cell binding-cell-principal">
              <strong>{principal(binding).name}</strong>
              {principal(binding).deleted && <span className="binding-cell-deleted">(deleted)</span>}
            </div>
            <div className="binding-cell binding-cell-kind">{principalKindLabel(binding)}</div>
            <div className="binding-cell binding-cell-role">{roleNameLabel(binding)}</div>
            <div className="binding-cell binding-cell-scope">
              {bindingPipelineId(binding) ? (
                <span className="kind-chip">scoped to pipeline {bindingPipelineId(binding)}</span>
              ) : (
                <span className="kind-chip">platform-wide</span>
              )}
              {bindingOrigin(binding) && bindingOrigin(binding) !== 'manual' && (
                <span className="kind-chip">{bindingOrigin(binding)}</span>
              )}
            </div>
            <div className="source-actions">
              <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={deleting === String(bindingId(binding))} onClick={() => removeBinding(binding)}>
                {deleting === String(bindingId(binding)) ? 'Removing…' : 'Remove'}
              </Button>
            </div>
          </div>
        ))}
      </section>
    </>
  );
}

// userUsername is shared with the users page; re-declare the small accessor
// here so this module stays self-contained.
const userUsername = user => field(user, 'username', 'Username');

function Roles() {
  const [roles, setRoles] = useState([]);
  const [permissions, setPermissions] = useState([]);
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
    ])
      .then(([roleList, permissionSet]) => {
        if (!Array.isArray(roleList)) {
          throw new Error('Unexpected response from the API');
        }
        setRoles(roleList);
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
        onSaved={() => {
          navigate({page: 'roles'});
          setRevision(value => value + 1);
        }}
        onCancel={() => navigate({page: 'roles'})}
      />
    );
  }

  // Search across all fields, then sort, then page the result.
  const ROLE_SORT_ACCESSORS = {
    name: roleName,
    description: roleDescription,
    permissions: role => rolePermissions(role).length,
    includes: role => roleIncludes(role).join(', '),
  };
  const filteredRoles = filterItems(roles, query, [
    roleName,
    roleDescription,
    role => rolePermissions(role).join(' '),
    role => roleIncludes(role).join(' '),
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