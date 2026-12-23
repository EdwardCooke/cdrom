import React, {useEffect, useState} from 'react';
import {Banner, Button, Checkbox, TextInput, Textarea} from '@primer/react';
import {KeyIcon, OrganizationIcon, PlusIcon, SyncIcon, TrashIcon} from '@primer/octicons-react';
import {navigate, onRouteChange, parsePath} from '../lib/router';
import {ListPager, ListSearch, SortableHeader, filterItems, paginate, readStoredPageSize, sortItems, storePageSize} from '../components/ListControls';

// Service account management (F-26): the admin surface for non-human
// identities used by automation. The API surface (thin proxies to the IdP):
// GET/POST /api/service-accounts, GET/PATCH/DELETE /api/service-accounts/{id},
// POST /api/service-accounts/{id}/keys/{slot}/rotate, POST .../disable,
// POST .../enable, POST .../roles, DELETE .../roles/{role},
// POST .../lockout/reset. Every account carries exactly two individually
// rotatable API-key slots; a slot's plaintext key is returned EXACTLY ONCE
// (at creation / rotation) and is never retrievable afterwards, so the
// one-time reveal below is the only place a key ever appears in the UI — it
// is never written to browser storage, URLs, or logs, and is dropped when
// dismissed or navigated away from.

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

const accountId = account => field(account, 'id', 'Id');
const accountLoginName = account => field(account, 'login_name', 'loginName') || '';
const accountDisplayName = account => field(account, 'display_name', 'displayName') || '';
const accountDescription = account => field(account, 'description', 'Description') || '';
const accountDisabled = account => Boolean(field(account, 'disabled', 'Disabled'));
const accountDeleted = account => Boolean(field(account, 'deleted', 'Deleted'));
const accountRoles = account => field(account, 'roles', 'Roles') || [];
const accountKeys = account => field(account, 'keys', 'Keys') || [];
const accountStatus = account => (accountDeleted(account) ? 'deleted' : accountDisabled(account) ? 'disabled' : 'active');
const slotNumber = slot => field(slot, 'slot', 'Slot');
const slotPrefix = slot => field(slot, 'key_prefix', 'keyPrefix') || '';
const slotGeneration = slot => field(slot, 'generation', 'Generation');
const slotRotatedAt = slot => field(slot, 'rotated_at', 'rotatedAt');

// The granular management permissions (F-26). Each control is gated by its
// own permission — UI visibility is not authorization; the API enforces the
// same checks server-side.
const PERM_CREATE = 'service-accounts.can-create';
const PERM_EDIT = 'service-accounts.can-edit';
const PERM_ROTATE = 'service-accounts.can-rotate-keys';
const PERM_DISABLE = 'service-accounts.can-disable';
const PERM_ENABLE = 'service-accounts.can-enable';
const PERM_DELETE = 'service-accounts.can-delete';
const PERM_ASSIGN = 'service-accounts.can-assign-roles';
const PERM_REMOVE = 'service-accounts.can-remove-roles';

// Reads a JSON response or throws its `error` detail. A 204 (delete) has no
// body and resolves to null.
async function jsonOrThrow(response) {
  if (!response.ok) {
    const detail = await response.json().catch(() => null);
    throw new Error(detail?.error || `Request failed (${response.status})`);
  }
  if (response.status === 204) return null;
  return response.json();
}

// Two role lists are equal when they hold the same members (order-insensitive).
function rolesEqual(a, b) {
  return a.length === b.length && a.every(role => b.includes(role));
}

// The one-time key display: shown after creation (both keys) or rotation (the
// single replacement). The plaintext lives only in this component's state and
// is dropped when the caller dismisses it.
function KeyReveal({title, keys, onDone}) {
  const [copied, setCopied] = useState('');

  async function copy(slot, key) {
    try {
      await navigator.clipboard.writeText(key);
      setCopied(slot);
      window.setTimeout(() => setCopied(''), 2000);
    } catch {
      // Clipboard unavailable (e.g. an insecure context): the text stays selectable.
    }
  }

  return (
    <div className="key-reveal">
      <Banner variant="warning" title="Copy these keys now — they are shown only once">
        {title} A key's plaintext is never stored and cannot be retrieved later; if it is lost, rotate the slot.
      </Banner>
      {keys.map(entry => (
        <div className="key-reveal-row" key={entry.slot}>
          <span className="key-reveal-slot">Key {entry.slot}</span>
          <code className="key-reveal-value">{entry.key}</code>
          <Button size="small" onClick={() => copy(entry.slot, entry.key)}>{copied === entry.slot ? 'Copied' : 'Copy'}</Button>
        </div>
      ))}
      <div className="form-actions">
        <Button variant="primary" onClick={onDone}>Done</Button>
      </div>
    </div>
  );
}

// The new-account form. On success the two plaintext keys are revealed exactly
// once (KeyReveal); dismissing it returns to the list.
function ServiceAccountForm({roles, canAssignRoles, onCreated, onCancel}) {
  const [loginName, setLoginName] = useState('');
  const [displayName, setDisplayName] = useState('');
  const [description, setDescription] = useState('');
  const [selectedRoles, setSelectedRoles] = useState([]);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');
  // The plaintext keys from the create response, shown exactly once.
  const [createdKeys, setCreatedKeys] = useState(null);

  function toggleRole(role) {
    setSelectedRoles(current => (current.includes(role) ? current.filter(item => item !== role) : [...current, role]));
  }

  async function submit(event) {
    event.preventDefault();
    setError('');
    if (!loginName.trim()) {
      setError('A login name is required.');
      return;
    }
    const body = {login_name: loginName.trim()};
    if (displayName.trim()) body.display_name = displayName.trim();
    if (description.trim()) body.description = description.trim();
    if (selectedRoles.length > 0) body.roles = selectedRoles;
    setSubmitting(true);
    try {
      const response = await fetch('/api/service-accounts', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body),
      });
      const result = await jsonOrThrow(response);
      setCreatedKeys((result?.keys || []).map(entry => ({slot: slotNumber(entry), key: field(entry, 'key', 'Key')})));
    } catch (reason) {
      setError(reason.message);
      setSubmitting(false);
    }
  }

  if (createdKeys) {
    return <KeyReveal title="The new account's two API keys:" keys={createdKeys} onDone={onCreated} />;
  }

  return (
    <form className="create-form" onSubmit={submit}>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / SERVICE ACCOUNTS / NEW</div>
          <h1>New service account</h1>
          <p className="subtitle">A non-human identity for automation, with two individually rotatable API keys.</p>
        </div>
        <Button onClick={onCancel} disabled={submitting}>Cancel</Button>
      </div>

      {error && <Banner variant="critical" title={error} onDismiss={() => setError('')}/>}

      <div className="field">
        <label htmlFor="sa-login-name">Login name</label>
        <TextInput id="sa-login-name" value={loginName} onChange={event => setLoginName(event.target.value)} placeholder="e.g. deploy-bot" required/>
        <span className="field-hint">The account's unique, immutable login identifier (the username half of its API-key credential).</span>
      </div>
      <div className="field">
        <label htmlFor="sa-display-name">Display name <span className="optional">(optional)</span></label>
        <TextInput id="sa-display-name" value={displayName} onChange={event => setDisplayName(event.target.value)} placeholder="e.g. Deployment bot"/>
      </div>
      <div className="field">
        <label htmlFor="sa-description">Description <span className="optional">(optional)</span></label>
        <Textarea id="sa-description" value={description} onChange={event => setDescription(event.target.value)} rows={2}/>
      </div>

      {canAssignRoles && (
        <div className="field">
          <label>Roles</label>
          <div className="role-checkboxes">
            {roles.map(role => (
              <label className="role-checkbox" key={role}>
                <Checkbox checked={selectedRoles.includes(role)} onChange={() => toggleRole(role)}/>
                {role}
              </label>
            ))}
          </div>
          <span className="field-hint">An account with no roles has no authorized operations. Granting a role requires holding it with sufficient scope.</span>
        </div>
      )}

      <div className="form-actions">
        <Button type="submit" variant="primary" disabled={submitting}>
          {submitting ? 'Creating…' : 'Create account'}
        </Button>
      </div>
    </form>
  );
}

// The detail / edit view of one account: metadata, roles, the two key slots
// (with per-slot rotation), and the lifecycle controls (disable / enable /
// lockout reset / delete).
function ServiceAccountDetail({id, roles, can, onBack}) {
  const [account, setAccount] = useState(null);
  const [loadError, setLoadError] = useState('');
  const [displayName, setDisplayName] = useState('');
  const [description, setDescription] = useState('');
  const [selectedRoles, setSelectedRoles] = useState([]);
  const [saving, setSaving] = useState(false);
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');
  const [actionError, setActionError] = useState('');
  // The plaintext key from a rotation, shown exactly once.
  const [revealedKey, setRevealedKey] = useState(null);

  useEffect(() => {
    const controller = new AbortController();
    fetch(`/api/service-accounts/${encodeURIComponent(id)}`, {signal: controller.signal})
      .then(jsonOrThrow)
      .then(data => {
        setAccount(data);
        setDisplayName(accountDisplayName(data));
        setDescription(accountDescription(data));
        setSelectedRoles(accountRoles(data));
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setLoadError(reason.message);
      });
    return () => controller.abort();
  }, [id]);

  async function saveMetadata(event) {
    event.preventDefault();
    setSaving(true);
    setError('');
    try {
      const response = await fetch(`/api/service-accounts/${encodeURIComponent(id)}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({display_name: displayName.trim(), description: description.trim()}),
      });
      setAccount(await jsonOrThrow(response));
    } catch (reason) {
      setError(reason.message);
    } finally {
      setSaving(false);
    }
  }

  // Role changes are a diff against the loaded account: additions go through
  // the assign endpoint, removals through the remove endpoint (each gated by
  // its own permission server-side).
  async function saveRoles() {
    const current = accountRoles(account);
    const added = selectedRoles.filter(role => !current.includes(role));
    const removed = current.filter(role => !selectedRoles.includes(role));
    setBusy('roles');
    setError('');
    try {
      let updated = null;
      if (added.length > 0) {
        updated = await jsonOrThrow(await fetch(`/api/service-accounts/${encodeURIComponent(id)}/roles`, {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({roles: added}),
        }));
      }
      for (const role of removed) {
        updated = await jsonOrThrow(await fetch(`/api/service-accounts/${encodeURIComponent(id)}/roles/${encodeURIComponent(role)}`, {method: 'DELETE'})) || updated;
      }
      if (updated) setAccount(updated);
    } catch (reason) {
      setError(reason.message);
    } finally {
      setBusy('');
    }
  }

  async function rotate(slot) {
    setBusy(`rotate-${slot}`);
    setActionError('');
    try {
      const response = await fetch(`/api/service-accounts/${encodeURIComponent(id)}/keys/${slot}/rotate`, {method: 'POST'});
      const result = await jsonOrThrow(response);
      setAccount(result.account);
      setRevealedKey({slot: slotNumber(result.key), key: field(result.key, 'key', 'Key')});
    } catch (reason) {
      setActionError(reason.message);
    } finally {
      setBusy('');
    }
  }

  async function lifecycle(action) {
    setBusy(action);
    setActionError('');
    try {
      const response = await fetch(`/api/service-accounts/${encodeURIComponent(id)}/${action}`, {method: 'POST'});
      setAccount(await jsonOrThrow(response));
    } catch (reason) {
      setActionError(reason.message);
    } finally {
      setBusy('');
    }
  }

  async function resetLockout() {
    setBusy('lockout');
    setActionError('');
    try {
      await jsonOrThrow(await fetch(`/api/service-accounts/${encodeURIComponent(id)}/lockout/reset`, {method: 'POST'}));
    } catch (reason) {
      setActionError(reason.message);
    } finally {
      setBusy('');
    }
  }

  async function remove() {
    // Destructive and irreversible: the account is tombstoned and both key
    // slots are zeroed; its name stays reserved.
    if (!window.confirm(`Delete service account "${accountLoginName(account)}"? This permanently tombstones the account and clears both API keys. This cannot be undone.`)) {
      return;
    }
    setBusy('delete');
    setActionError('');
    try {
      await jsonOrThrow(await fetch(`/api/service-accounts/${encodeURIComponent(id)}`, {method: 'DELETE'}));
      onBack();
    } catch (reason) {
      setActionError(reason.message);
      setBusy('');
    }
  }

  if (loadError) {
    return (
      <>
        <div className="page-heading">
          <div>
            <div className="eyebrow">ADMIN / SERVICE ACCOUNTS</div>
            <h1>Service account</h1>
          </div>
          <Button onClick={onBack}>Back</Button>
        </div>
        <div className="message error"><strong>Unable to load the service account.</strong><span>{loadError}</span></div>
      </>
    );
  }

  if (!account) {
    return <div className="message">Loading service account...</div>;
  }

  // While a rotated key is on screen it is the only thing shown (the plaintext
  // must not linger alongside the rest of the page).
  if (revealedKey) {
    return (
      <KeyReveal
        title={`The replacement key for slot ${revealedKey.slot} (the previous key has stopped working):`}
        keys={[revealedKey]}
        onDone={() => setRevealedKey(null)}
      />
    );
  }

  const deleted = accountDeleted(account);
  const disabled = accountDisabled(account);
  const currentRoles = accountRoles(account);
  const canEditRoles = can(PERM_ASSIGN) || can(PERM_REMOVE);

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / SERVICE ACCOUNTS / EDIT</div>
          <h1>{accountLoginName(account)}</h1>
          <p className="subtitle">
            {accountDisplayName(account) || 'No display name'} · {accountStatus(account)}
            {deleted && field(account, 'deleted_at', 'deletedAt') ? ` · deleted ${field(account, 'deleted_at', 'deletedAt')}` : ''}
          </p>
        </div>
        <div className="heading-actions">
          <Button onClick={onBack}>Back</Button>
        </div>
      </div>

      {actionError && <Banner variant="critical" title={actionError} onDismiss={() => setActionError('')}/>}
      {error && <Banner variant="critical" title={error} onDismiss={() => setError('')}/>}

      <form className="create-form" onSubmit={saveMetadata}>
        <div className="field">
          <label htmlFor="sa-edit-display-name">Display name</label>
          <TextInput id="sa-edit-display-name" value={displayName} onChange={event => setDisplayName(event.target.value)} disabled={deleted || !can(PERM_EDIT)}/>
        </div>
        <div className="field">
          <label htmlFor="sa-edit-description">Description</label>
          <Textarea id="sa-edit-description" value={description} onChange={event => setDescription(event.target.value)} rows={2} disabled={deleted || !can(PERM_EDIT)}/>
        </div>
        {can(PERM_EDIT) && !deleted && (
          <div className="form-actions">
            <Button type="submit" variant="primary" disabled={saving}>{saving ? 'Saving…' : 'Save'}</Button>
          </div>
        )}
      </form>

      <div className="section-heading"><h2>Roles</h2></div>
      <section className="pipeline-list" aria-live="polite">
        <div className="sa-roles">
          <div className="role-checkboxes">
            {roles.map(role => (
              <label className="role-checkbox" key={role}>
                <Checkbox
                  checked={selectedRoles.includes(role)}
                  onChange={() => setSelectedRoles(current => (current.includes(role) ? current.filter(item => item !== role) : [...current, role]))}
                  disabled={deleted || !canEditRoles}
                />
                {role}
              </label>
            ))}
          </div>
          <span className="field-hint">
            {deleted
              ? 'A deleted account keeps its role history but cannot be mutated.'
              : canEditRoles
                ? "Changes take effect on the account's next request — there is no token expiry to wait for."
                : "You do not have permission to change this account's roles."}
          </span>
          {canEditRoles && !deleted && (
            <div className="form-actions">
              <Button variant="primary" disabled={busy === 'roles' || rolesEqual(selectedRoles, currentRoles)} onClick={saveRoles}>
                {busy === 'roles' ? 'Saving…' : 'Save roles'}
              </Button>
            </div>
          )}
        </div>
      </section>

      <div className="section-heading"><h2>API keys</h2></div>
      <section className="pipeline-list" aria-live="polite">
        {accountKeys(account).map(slot => (
          <div className="sa-slot" key={slotNumber(slot)}>
            <span className="pipeline-icon"><KeyIcon size={16} /></span>
            <div className="sa-slot-main">
              <strong>Slot {slotNumber(slot)}</strong>
              <div className="source-meta">
                <span className="source-credential">prefix: {slotPrefix(slot) || '—'}</span>
                <span className="source-credential">generation {slotGeneration(slot)}</span>
                {slotRotatedAt(slot) && <span className="source-credential">rotated {slotRotatedAt(slot)}</span>}
              </div>
            </div>
            {can(PERM_ROTATE) && !deleted && (
              <div className="source-actions">
                <Button size="small" disabled={busy === `rotate-${slotNumber(slot)}`} onClick={() => rotate(slotNumber(slot))}>
                  {busy === `rotate-${slotNumber(slot)}` ? 'Rotating…' : 'Rotate'}
                </Button>
              </div>
            )}
          </div>
        ))}
        {accountKeys(account).length === 0 && <div className="message">No key slots.</div>}
      </section>
      <span className="field-hint">Rotating a slot replaces only that slot's key; the other slot keeps working. Rotation is allowed while the account is disabled but does not re-enable it.</span>

      <div className="section-heading"><h2>Lifecycle</h2></div>
      <section className="pipeline-list" aria-live="polite">
        <div className="sa-lifecycle">
          {!deleted && can(PERM_DISABLE) && !disabled && (
            <Button variant="danger" disabled={busy === 'disable'} onClick={() => lifecycle('disable')}>
              {busy === 'disable' ? 'Disabling…' : 'Disable'}
            </Button>
          )}
          {!deleted && can(PERM_ENABLE) && disabled && (
            <Button disabled={busy === 'enable'} onClick={() => lifecycle('enable')}>
              {busy === 'enable' ? 'Enabling…' : 'Enable'}
            </Button>
          )}
          {!deleted && can(PERM_DISABLE) && (
            <Button disabled={busy === 'lockout'} onClick={resetLockout}>
              {busy === 'lockout' ? 'Resetting…' : 'Reset key lockout'}
            </Button>
          )}
          {can(PERM_DELETE) && !deleted && (
            <Button variant="danger" leadingVisual={TrashIcon} disabled={busy === 'delete'} onClick={remove}>
              {busy === 'delete' ? 'Deleting…' : 'Delete'}
            </Button>
          )}
          {deleted && <span className="field-hint">This account is deleted (tombstoned); its name stays reserved and both key slots are cleared.</span>}
        </div>
      </section>
    </>
  );
}

function ServiceAccounts({systemInfo}) {
  const [accounts, setAccounts] = useState([]);
  const [roles, setRoles] = useState([]);
  const [permissions, setPermissions] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [includeDeleted, setIncludeDeleted] = useState(false);
  const [busy, setBusy] = useState('');
  const [actionError, setActionError] = useState('');
  // The sub-view (list / new / edit) lives in the URL pathname (clean URLs)
  // so a refresh or a copied URL returns to the same place.
  const [route, setRoute] = useState(() => parsePath(window.location.pathname));
  useEffect(() => onRouteChange(setRoute), []);
  const view = route.view === 'new' ? 'new' : route.view === 'edit' ? route.id : null;

  // Client-side search + pagination over the loaded list. The page-size
  // preference is stored so it is reused when returning to the page.
  const [query, setQuery] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(() => readStoredPageSize('service-accounts', 20));
  // The active sort column + direction. Defaults to the first column
  // (Login name, ascending) so the list always has a visible sort order.
  const [sort, setSort] = useState({column: 'login', direction: 'asc'});

  // Service-account authentication is a deployment switch (GET /api/system/info);
  // when it is off the endpoints respond 501, so the page says so instead of
  // showing a confusing error. Null system info (still loading) is treated as
  // enabled so the surface is not briefly hidden on load.
  const authInfo = systemInfo ? field(systemInfo, 'auth', 'Auth') : null;
  const enabled = !authInfo || field(authInfo, 'service_accounts', 'ServiceAccounts') !== false;

  const can = permission => permissions.includes(permission);

  function changeSort(column, direction) {
    setSort({column, direction});
    setPage(1);
  }

  function changePageSize(value) {
    setPageSize(value);
    setPage(1);
    storePageSize('service-accounts', value);
  }

  useEffect(() => {
    if (!enabled) {
      setStatus('ready');
      return undefined;
    }
    const controller = new AbortController();
    setStatus('loading');
    Promise.all([
      fetch(`/api/service-accounts${includeDeleted ? '?include_deleted=true' : ''}`, {signal: controller.signal}).then(response => {
        if (response.status === 403) throw new Error('You do not have permission to view service accounts (service-accounts.can-view).');
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch('/api/roles', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
      fetch('/api/me/permissions', {signal: controller.signal}).then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      }),
    ])
      .then(([accountList, roleList, permissionSet]) => {
        if (!Array.isArray(accountList) || !Array.isArray(roleList)) {
          throw new Error('Unexpected response from the API');
        }
        setAccounts(accountList);
        setRoles(roleList.map(role => field(role, 'name', 'Name')).filter(Boolean));
        // The caller's effective platform-wide permissions: used to hide the
        // actions they cannot use instead of surfacing 403s.
        setPermissions(Array.isArray(permissionSet?.platform_wide) ? permissionSet.platform_wide : []);
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
        setStatus('error');
      });
    return () => controller.abort();
  }, [revision, includeDeleted, enabled]);

  async function toggleDisabled(account) {
    const id = String(accountId(account));
    const action = accountDisabled(account) ? 'enable' : 'disable';
    setBusy(id);
    setActionError('');
    try {
      await jsonOrThrow(await fetch(`/api/service-accounts/${encodeURIComponent(id)}/${action}`, {method: 'POST'}));
      setRevision(value => value + 1);
    } catch (reason) {
      setActionError(reason.message);
    } finally {
      setBusy('');
    }
  }

  async function remove(account) {
    const id = String(accountId(account));
    // Destructive and irreversible: the account is tombstoned and both key
    // slots are zeroed; its name stays reserved.
    if (!window.confirm(`Delete service account "${accountLoginName(account)}"? This permanently tombstones the account and clears both API keys. This cannot be undone.`)) {
      return;
    }
    setBusy(id);
    setActionError('');
    try {
      await jsonOrThrow(await fetch(`/api/service-accounts/${encodeURIComponent(id)}`, {method: 'DELETE'}));
      setRevision(value => value + 1);
    } catch (reason) {
      setActionError(reason.message);
    } finally {
      setBusy('');
    }
  }

  if (view) {
    if (view === 'new') {
      return (
        <ServiceAccountForm
          roles={roles}
          canAssignRoles={can(PERM_ASSIGN)}
          onCreated={() => {
            navigate({page: 'service-accounts'});
            setRevision(value => value + 1);
          }}
          onCancel={() => navigate({page: 'service-accounts'})}
        />
      );
    }
    return (
      <ServiceAccountDetail
        id={view}
        roles={roles}
        can={can}
        onBack={() => {
          navigate({page: 'service-accounts'});
          setRevision(value => value + 1);
        }}
      />
    );
  }

  // Search across all fields, then sort, then page the result.
  const SA_SORT_ACCESSORS = {
    login: accountLoginName,
    display: accountDisplayName,
    roles: account => accountRoles(account).join(', '),
    status: accountStatus,
    keys: account => accountKeys(account).map(slot => `${slotNumber(slot)}:${slotPrefix(slot)}`).join(' '),
  };
  const filteredAccounts = filterItems(accounts, query, [
    accountLoginName,
    accountDisplayName,
    accountDescription,
    account => accountRoles(account).join(' '),
    accountStatus,
    account => accountKeys(account).map(slot => slotPrefix(slot)).join(' '),
  ]);
  const sortedAccounts = sort ? sortItems(filteredAccounts, SA_SORT_ACCESSORS[sort.column], sort.direction) : filteredAccounts;
  const pagedAccounts = paginate(sortedAccounts, page, pageSize);

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / SERVICE ACCOUNTS</div>
          <h1>Service accounts</h1>
          <p className="subtitle">Non-human identities for automation, each with two individually rotatable API keys.</p>
        </div>
        <div className="heading-actions">
          {can(PERM_CREATE) && (
            <Button leadingVisual={PlusIcon} onClick={() => navigate({page: 'service-accounts', view: 'new'})}>New account</Button>
          )}
          <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
        </div>
      </div>

      {!enabled && (
        <Banner variant="warning" title="Service account authentication is not enabled">
          Enable it in the API's configuration (auth.service_account) to manage service accounts here.
        </Banner>
      )}

      {enabled && actionError && <Banner variant="critical" title={actionError} onDismiss={() => setActionError('')}/>}

      {enabled && (
        <>
          <div className="section-heading">
            <h2>All service accounts</h2>
            {status === 'ready' && <span className="count">{accounts.length}</span>}
            <label className="sa-include-deleted">
              <Checkbox checked={includeDeleted} onChange={() => {setIncludeDeleted(value => !value); setPage(1);}}/>
              Show deleted
            </label>
          </div>

          {status === 'ready' && accounts.length > 0 && (
            <div className="list-toolbar">
              <ListSearch query={query} onQueryChange={value => {setQuery(value); setPage(1);}} />
              <ListPager
                page={page}
                pageSize={pageSize}
                pageCount={pageSize === 'all' ? 1 : Math.max(1, Math.ceil(filteredAccounts.length / pageSize))}
                onPageChange={setPage}
                onPageSizeChange={changePageSize}
                total={accounts.length}
                filteredTotal={filteredAccounts.length}
              />
            </div>
          )}

          <section className="pipeline-list sa-list" aria-live="polite">
            {status === 'ready' && accounts.length > 0 && (
              <div className="list-header-row">
                <span className="list-header-spacer" aria-hidden="true" />
                <SortableHeader label="Login name" column="login" sort={sort} onSort={changeSort} />
                <SortableHeader label="Display name" column="display" sort={sort} onSort={changeSort} />
                <SortableHeader label="Roles" column="roles" sort={sort} onSort={changeSort} />
                <SortableHeader label="Status" column="status" sort={sort} onSort={changeSort} />
                <SortableHeader label="Keys" column="keys" sort={sort} onSort={changeSort} />
                <span className="list-header-spacer" aria-hidden="true" />
              </div>
            )}
            {status === 'loading' && <div className="message">Loading service accounts...</div>}
            {status === 'error' && <div className="message error"><strong>Unable to load service accounts.</strong><span>{error}</span></div>}
            {status === 'ready' && accounts.length === 0 && (
              <div className="message empty">
                <span className="empty-icon"><OrganizationIcon size={20} /></span>
                <strong>No service accounts yet</strong>
                <span>Create a service account to give automation its own identity and API keys.</span>
              </div>
            )}
            {status === 'ready' && accounts.length > 0 && filteredAccounts.length === 0 && (
              <div className="message empty">
                <span className="empty-icon"><OrganizationIcon size={20} /></span>
                <strong>No matching service accounts</strong>
                <span>No accounts match your search.</span>
              </div>
            )}
            {status === 'ready' && pagedAccounts.map(account => {
              const id = String(accountId(account));
              const deleted = accountDeleted(account);
              const disabled = accountDisabled(account);
              return (
                <div className="pipeline-row sa-row" key={id}>
                  <span className="pipeline-icon"><OrganizationIcon size={16} /></span>
                  <div className="sa-cell sa-cell-login"><strong>{accountLoginName(account)}</strong></div>
                  <div className="sa-cell sa-cell-display">{accountDisplayName(account) || <span className="sa-cell-empty">—</span>}</div>
                  <div className="sa-cell sa-cell-roles">
                    {accountRoles(account).length > 0 ? (
                      <span className="role-chips">
                        {accountRoles(account).map(role => <span className="role-chip" key={role}>{role}</span>)}
                      </span>
                    ) : <span className="sa-cell-empty">—</span>}
                  </div>
                  <div className="sa-cell sa-cell-status">
                    {deleted && <span className="kind-chip">deleted</span>}
                    {!deleted && disabled && <span className="kind-chip">disabled</span>}
                    {!deleted && !disabled && <span className="kind-chip">active</span>}
                  </div>
                  <div className="sa-cell sa-cell-keys">
                    {accountKeys(account).map(slot => (
                      <span className="kind-chip" key={slotNumber(slot)}>
                        {slotNumber(slot)}: {slotPrefix(slot) || '—'}
                      </span>
                    ))}
                  </div>
                  <div className="source-actions">
                    <Button size="small" onClick={() => navigate({page: 'service-accounts', view: 'edit', id})}>Edit</Button>
                    {!deleted && can(PERM_DISABLE) && !disabled && (
                      <Button size="small" disabled={busy === id} onClick={() => toggleDisabled(account)}>
                        {busy === id ? '…' : 'Disable'}
                      </Button>
                    )}
                    {!deleted && can(PERM_ENABLE) && disabled && (
                      <Button size="small" disabled={busy === id} onClick={() => toggleDisabled(account)}>
                        {busy === id ? '…' : 'Enable'}
                      </Button>
                    )}
                    {!deleted && can(PERM_DELETE) && (
                      <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={busy === id} onClick={() => remove(account)}>
                        {busy === id ? 'Deleting…' : 'Delete'}
                      </Button>
                    )}
                  </div>
                </div>
              );
            })}
          </section>

          {status === 'ready' && accounts.length > 0 && (
            <div className="list-toolbar list-toolbar-bottom">
              <ListPager
                page={page}
                pageSize={pageSize}
                pageCount={pageSize === 'all' ? 1 : Math.max(1, Math.ceil(filteredAccounts.length / pageSize))}
                onPageChange={setPage}
                onPageSizeChange={changePageSize}
                total={accounts.length}
                filteredTotal={filteredAccounts.length}
              />
            </div>
          )}
        </>
      )}
    </>
  );
}

export default ServiceAccounts;