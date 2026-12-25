import React, {useEffect, useState} from 'react';
import {Banner, Button, Checkbox, TextInput} from '@primer/react';
import {PersonIcon, PlusIcon, SyncIcon} from '@primer/octicons-react';
import {navigate, onRouteChange, parsePath} from '../lib/router';
import {ListPager, ListSearch, SortableHeader, filterItems, paginate, readStoredPageSize, sortItems, storePageSize} from '../components/ListControls';
import UserDeleteCard from '../components/UserDeleteCard';

// User management (F-28): the admin surface for the local user directory. The
// API surface: GET /api/users (list; ?include_deleted=true for tombstoned),
// POST /api/users (create), PUT /api/users/{id} (update profile/roles/password),
// DELETE /api/users/{id} (deprovision). These require an authenticated admin
// caller (users.can-manage, or the admin role). When SCIM is enabled the
// corporate directory owns the identity fields, so add/remove is hidden and
// SCIM-managed users' identity fields are locked (the API enforces this).

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

const userId = user => field(user, 'id', 'Id');
const userUsername = user => field(user, 'username', 'Username');
const userFirstName = user => field(user, 'first_name', 'FirstName', 'firstName');
const userLastName = user => field(user, 'last_name', 'LastName', 'lastName');
const userEmail = user => field(user, 'email', 'Email');
const userRoles = user => field(user, 'roles', 'Roles') || [];
const userActive = user => field(user, 'active', 'Active');
const userProvisioned = user => Boolean(field(user, 'provisioned', 'Provisioned'));
const userExternalId = user => field(user, 'external_id', 'ExternalId', 'externalId');
const userDeletedAt = user => field(user, 'deleted_at', 'DeletedAt', 'deletedAt');

function UserForm({existing, roles, onSaved, onCancel}) {
  const initialUser = existing && typeof existing === 'object' ? existing : null;
  const [username, setUsername] = useState(initialUser ? userUsername(initialUser) : '');
  const [firstName, setFirstName] = useState(initialUser ? userFirstName(initialUser) : '');
  const [lastName, setLastName] = useState(initialUser ? userLastName(initialUser) : '');
  const [email, setEmail] = useState(initialUser ? userEmail(initialUser) : '');
  const [password, setPassword] = useState('');
  const [selectedRoles, setSelectedRoles] = useState(initialUser ? userRoles(initialUser) : []);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  // A SCIM-managed user's identity fields are controlled by the corporate
  // directory; the API refuses any touch of them (409), so the form locks them
  // and only offers the role set.
  const scimManaged = initialUser ? userProvisioned(initialUser) && Boolean(userExternalId(initialUser)) : false;

  function toggleRole(role) {
    setSelectedRoles(current => (current.includes(role) ? current.filter(r => r !== role) : [...current, role]));
  }

  async function submit(event) {
    event.preventDefault();
    setError('');
    if (!existing && !username.trim()) {
      setError('A username is required.');
      return;
    }
    if (!existing && !password) {
      setError('A password is required.');
      return;
    }
    const body = {roles: selectedRoles};
    if (!scimManaged) {
      if (username.trim()) body.username = username.trim();
      if (firstName.trim()) body.first_name = firstName.trim();
      if (lastName.trim()) body.last_name = lastName.trim();
      if (email.trim()) body.email = email.trim();
      if (password) body.password = password;
    }
    setSubmitting(true);
    try {
      const response = await fetch(
        existing ? `/api/users/${encodeURIComponent(userId(existing))}` : '/api/users',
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
    <form className="create-form" onSubmit={submit} autoComplete="off">
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / USERS / {existing ? 'EDIT' : 'NEW'}</div>
          <h1>{existing ? 'Edit user' : 'New user'}</h1>
          <p className="subtitle">
            {scimManaged
              ? 'This user is managed by the corporate directory; only its roles can be changed here.'
              : 'Create a local user and assign its roles.'}
          </p>
        </div>
        <Button onClick={onCancel} disabled={submitting}>Cancel</Button>
      </div>

      {error && <Banner variant="critical" title={error} onDismiss={() => setError('')}/>}

      {!scimManaged && (
        <>
          <div className="field">
            <label htmlFor="user-username">Username</label>
            <TextInput
              id="user-username"
              name="cdrom-username"
              autoComplete="off"
              data-1p-ignore="true"
              data-lpignore="true"
              data-form-type="other"
              data-brave-password-manager-ignore="true"
              data-proton-pass-ignore="true"
              data-bitwarden-ignore="true"
              value={username}
              onChange={event => setUsername(event.target.value)}
              placeholder="e.g. jdoe"
              required
            />
            {existing && <span className="field-hint">The username is the user's unique login identifier (case-insensitive).</span>}
          </div>
          <div className="field-row">
            <div className="field">
              <label htmlFor="user-first-name">First name</label>
              <TextInput id="user-first-name" value={firstName} onChange={event => setFirstName(event.target.value)} placeholder="e.g. Jane"/>
            </div>
            <div className="field">
              <label htmlFor="user-last-name">Last name</label>
              <TextInput id="user-last-name" value={lastName} onChange={event => setLastName(event.target.value)} placeholder="e.g. Doe"/>
            </div>
          </div>
          <div className="field">
            <label htmlFor="user-email">Email <span className="optional">(optional)</span></label>
            <TextInput id="user-email" type="email" value={email} onChange={event => setEmail(event.target.value)} placeholder="e.g. jane@example.com"/>
            <span className="field-hint">Informational only — never a lookup key.</span>
          </div>
          <div className="field">
            <label htmlFor="user-password">{existing ? 'New password' : 'Password'}</label>
            <TextInput
              id="user-password"
              type="password"
              name="cdrom-password"
              autoComplete="off"
              data-1p-ignore="true"
              data-lpignore="true"
              data-form-type="other"
              data-brave-password-manager-ignore="true"
              data-proton-pass-ignore="true"
              data-bitwarden-ignore="true"
              value={password}
              onChange={event => setPassword(event.target.value)}
              placeholder={existing ? '••••••••  (leave blank to keep)' : 'e.g. a strong password'}
              required={!existing}
            />
            {existing && <span className="field-hint">Leave blank to keep the existing password.</span>}
          </div>
        </>
      )}

      <div className="field">
        <label>Roles</label>
        <div className="role-checkboxes">
          {roles.map(role => (
            <label className="role-checkbox" key={role}>
              <Checkbox
                checked={selectedRoles.includes(role)}
                onChange={() => toggleRole(role)}
              />
              {role}
            </label>
          ))}
        </div>
        <span className="field-hint">The roles stamped onto the user's tokens; they determine what the user can do.</span>
      </div>

      <div className="form-actions">
        <Button type="submit" variant="primary" disabled={submitting}>
          {submitting ? 'Saving…' : existing ? 'Save user' : 'Create user'}
        </Button>
      </div>
    </form>
    {/* The DANGER ZONE, at the bottom like the pipeline settings page: the
        destructive remove lives apart from the routine configuration above.
        Rendered OUTSIDE the form (the delete card carries its own dialog).
        Hidden for SCIM-managed users (the directory owns their lifecycle)
        and for already-deprovisioned users. */}
    {existing && !scimManaged && !userDeletedAt(existing) && (
      <div className="danger-zone">
        <h2 className="danger-zone-heading">Danger</h2>
        <UserDeleteCard
          id={userId(existing)}
          username={userUsername(existing)}
          onDeleted={() => onSaved()}
        />
      </div>
    )}
    </>
  );
}

function Users({systemInfo}) {
  const [users, setUsers] = useState([]);
  const [roles, setRoles] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [route, setRoute] = useState(() => parsePath(window.location.pathname));
  useEffect(() => onRouteChange(setRoute), []);
  const view = route.view === 'new' ? 'new' : route.view === 'edit' ? route.id : null;

  // Client-side search + pagination over the loaded user list. The page-size
  // preference is stored so it is reused when returning to the page.
  const [query, setQuery] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(() => readStoredPageSize('users', 20));
  // The active sort column + direction. Defaults to the first column
  // (Username, ascending) so the list always has a visible sort order.
  const [sort, setSort] = useState({column: 'username', direction: 'asc'});

  function changeSort(column, direction) {
    setSort({column, direction});
    setPage(1);
  }

  function changePageSize(value) {
    setPageSize(value);
    setPage(1);
    storePageSize('users', value);
  }

  // SCIM enabled ⇒ the corporate directory owns user provisioning; hide the
  // add/remove surface (the API would refuse local mutation of SCIM-managed
  // identity fields anyway). Null system info (still loading) is treated as
  // SCIM-off so the surface is not briefly hidden on load.
  const idpInfo = systemInfo ? field(systemInfo, 'idp', 'Idp') : null;
  const scimEnabled = idpInfo ? Boolean(field(idpInfo, 'scim', 'Scim')) : false;

  useEffect(() => {
    const controller = new AbortController();
    setStatus('loading');
    Promise.all([
      fetch('/api/users', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch('/api/roles', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
    ])
      .then(([userList, roleList]) => {
        if (!Array.isArray(userList) || !Array.isArray(roleList)) {
          throw new Error('Unexpected response from the API');
        }
        setUsers(userList);
        setRoles(roleList.map(role => field(role, 'name', 'Name')).filter(Boolean));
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
    const existing = view === 'new' ? null : users.find(user => String(userId(user)) === view) || null;
    return (
      <UserForm
        existing={existing}
        roles={roles}
        onSaved={() => {
          navigate({page: 'users'});
          setRevision(value => value + 1);
        }}
        onCancel={() => navigate({page: 'users'})}
      />
    );
  }

  // Search across all fields, then sort, then page the result.
  const USER_SORT_ACCESSORS = {
    username: userUsername,
    name: user => [userFirstName(user), userLastName(user)].filter(Boolean).join(' '),
    email: userEmail,
    roles: user => userRoles(user).join(', '),
  };
  const filteredUsers = filterItems(users, query, [
    userUsername,
    userFirstName,
    userLastName,
    userEmail,
    user => userRoles(user).join(' '),
    user => (userProvisioned(user) ? 'scim' : ''),
    user => (userDeletedAt(user) ? 'deprovisioned' : ''),
    user => (userActive(user) === false ? 'inactive' : ''),
  ]);
  const sortedUsers = sort ? sortItems(filteredUsers, USER_SORT_ACCESSORS[sort.column], sort.direction) : filteredUsers;
  const pagedUsers = paginate(sortedUsers, page, pageSize);

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / USERS</div>
          <h1>Users</h1>
          <p className="subtitle">The local user directory and its role assignments.</p>
        </div>
        <div className="heading-actions">
          {!scimEnabled && (
            <Button leadingVisual={PlusIcon} onClick={() => navigate({page: 'users', view: 'new'})}>New user</Button>
          )}
          <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
        </div>
      </div>

      {scimEnabled && (
        <Banner variant="warning" title="SCIM is enabled">
          User provisioning is owned by the corporate directory. Local add/remove is disabled; SCIM-managed users' identity fields are locked (only roles can be edited).
        </Banner>
      )}

      <div className="section-heading"><h2>All users</h2>{status === 'ready' && <span className="count">{users.length}</span>}</div>

      {status === 'ready' && users.length > 0 && (
        <div className="list-toolbar">
          <ListSearch query={query} onQueryChange={value => {setQuery(value); setPage(1);}} />
          <ListPager
            page={page}
            pageSize={pageSize}
            pageCount={pageSize === 'all' ? 1 : Math.max(1, Math.ceil(filteredUsers.length / pageSize))}
            onPageChange={setPage}
            onPageSizeChange={changePageSize}
            total={users.length}
            filteredTotal={filteredUsers.length}
          />
        </div>
      )}

      <section className="pipeline-list" aria-live="polite">
        {status === 'ready' && users.length > 0 && (
          <div className="list-header-row">
            <span className="list-header-spacer" aria-hidden="true" />
            <SortableHeader label="Username" column="username" sort={sort} onSort={changeSort} />
            <SortableHeader label="Name" column="name" sort={sort} onSort={changeSort} />
            <SortableHeader label="Email" column="email" sort={sort} onSort={changeSort} />
            <SortableHeader label="Roles" column="roles" sort={sort} onSort={changeSort} />
            <span className="list-header-spacer" aria-hidden="true" />
          </div>
        )}
        {status === 'loading' && <div className="message">Loading users...</div>}
        {status === 'error' && <div className="message error"><strong>Unable to load users.</strong><span>{error}</span></div>}
        {status === 'ready' && users.length === 0 && (
          <div className="message empty">
            <span className="empty-icon"><PersonIcon size={20} /></span>
            <strong>No users yet</strong>
            <span>Create a user to sign in to Cdrom.</span>
          </div>
        )}
        {status === 'ready' && users.length > 0 && filteredUsers.length === 0 && (
          <div className="message empty">
            <span className="empty-icon"><PersonIcon size={20} /></span>
            <strong>No matching users</strong>
            <span>No users match your search.</span>
          </div>
        )}
        {status === 'ready' && pagedUsers.map(user => {
          const id = userId(user);
          const name = [userFirstName(user), userLastName(user)].filter(Boolean).join(' ');
          const username = userUsername(user);
          const deleted = Boolean(userDeletedAt(user));
          return (
            <div className="pipeline-row user-row row-linked" key={id}>
              <span className="pipeline-icon"><PersonIcon size={16} /></span>
              <div className="user-cell user-cell-username">
                {/* STRETCHED LINK (the pipelines-list pattern): the USERNAME
                    is a real anchor (modifier-clicks / middle-click work),
                    stretched over the WHOLE ROW by ::after — the pointer
                    target is the entire row. Plain left-clicks are
                    intercepted for SPA-speed navigation. */}
                <a
                  className="stretch-link"
                  href={`/users/${encodeURIComponent(id)}`}
                  onClick={event => {
                    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                    event.preventDefault();
                    navigate({page: 'users', view: 'edit', id: String(id)});
                  }}
                >
                  <strong>{username}</strong>
                </a>
              </div>
              <div className="user-cell user-cell-name">{name || <span className="user-cell-empty">—</span>}</div>
              <div className="user-cell user-cell-email">{userEmail(user) || <span className="user-cell-empty">—</span>}</div>
              <div className="user-cell user-cell-roles">
                {userRoles(user).length > 0 ? (
                  <span className="role-chips">
                    {userRoles(user).map(role => <span className="role-chip" key={role}>{role}</span>)}
                  </span>
                ) : <span className="user-cell-empty">—</span>}
                {userProvisioned(user) && <span className="kind-chip">scim</span>}
                {deleted && <span className="kind-chip">deprovisioned</span>}
                {!deleted && userActive(user) === false && <span className="kind-chip">inactive</span>}
              </div>
            </div>
          );
        })}
      </section>

      {status === 'ready' && users.length > 0 && (
        <div className="list-toolbar list-toolbar-bottom">
          <ListPager
            page={page}
            pageSize={pageSize}
            pageCount={pageSize === 'all' ? 1 : Math.max(1, Math.ceil(filteredUsers.length / pageSize))}
            onPageChange={setPage}
            onPageSizeChange={changePageSize}
            total={users.length}
            filteredTotal={filteredUsers.length}
          />
        </div>
      )}
    </>
  );
}

export default Users;