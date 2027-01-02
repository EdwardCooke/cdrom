import React, {useCallback, useEffect, useState} from 'react';
import {Banner, Button, Dialog, TextInput} from '@primer/react';
import {KeyIcon, PlusIcon} from '@primer/octicons-react';
import {apiFetch} from '../lib/session';
import {navigate} from '../lib/router';
import {usePermissions} from '../lib/permissions';
import {SelectPicker} from '../components/SelectPicker';
import {mappingId, mappingName} from './ScimMappings';

// The SCIM tab of the Authentication view (F-28.2): the bounded pool of
// connector keys that authenticate against the IdP's /scim/v2 surface.
// Keys are minted here (plaintext shown exactly once), edited (description
// / expiration), revoked (instant, undoable for 24 h), and reinstated.
// The pool is capped at five non-revoked keys server-side.
//
// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

export const keyId = key => field(key, 'identifier', 'Identifier') || '';
export const keyDescription = key => field(key, 'description', 'Description') || '';
export const keyPrefix = key => field(key, 'prefix', 'Prefix') || '';
export const keyCreatedBy = key => field(key, 'created_by', 'createdBy', 'CreatedBy') || '';
export const keyCreatedAt = key => field(key, 'created_at', 'createdAt', 'CreatedAt') || '';
export const keyExpiresAt = key => field(key, 'expires_at', 'expiresAt', 'ExpiresAt') || null;
export const keyLastUsedAt = key => field(key, 'last_used_at', 'lastUsedAt', 'LastUsedAt') || null;
export const keyRevoked = key => Boolean(field(key, 'revoked', 'Revoked'));
export const keyRevokedAt = key => field(key, 'revoked_at', 'revokedAt', 'RevokedAt') || null;
export const keyMappingGroupId = key => Number(field(key, 'mapping_group_id', 'mappingGroupId', 'MappingGroupId')) || 0;

// Granular permissions (F-28.2). Each control is gated by its own
// permission — UI visibility is not authorization; the API enforces the
// same checks server-side.
export const PERM_VIEW = 'scim-keys.can-view';
export const PERM_CREATE = 'scim-keys.can-create';
export const PERM_EDIT = 'scim-keys.can-edit';
export const PERM_REVOKE = 'scim-keys.can-revoke';
export const PERM_REINSTATE = 'scim-keys.can-reinstate';
export const PERM_DELETE = 'scim-keys.can-delete';

// Reads a JSON response or throws its `error` detail.
export async function jsonOrThrow(response) {
  if (!response.ok) {
    const detail = await response.json().catch(() => null);
    throw new Error(detail?.error || `Request failed (${response.status})`);
  }
  return response.json();
}

// Dates render in the viewer's locale (times are UTC internally).
export function formatDate(value) {
  if (!value) return '';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? String(value) : date.toLocaleString();
}

// datetime-local <-> RFC 3339 conversion for the expiration picker.
export function toLocalInput(iso) {
  if (!iso) return '';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '';
  const pad = value => String(value).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

export function fromLocalInput(local) {
  if (!local) return null;
  const date = new Date(local);
  return Number.isNaN(date.getTime()) ? null : date.toISOString();
}

// The one-time key display after creation: the plaintext lives only in
// this component's state and is dropped when dismissed.
function KeyReveal({plaintext, onDone}) {
  const [copied, setCopied] = useState(false);
  async function copy() {
    try {
      await navigator.clipboard.writeText(plaintext);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 2000);
    } catch {
      // Clipboard unavailable (e.g. an insecure context): the text stays selectable.
    }
  }
  return (
    <div className="key-reveal">
      <Banner variant="warning" title="Copy this key now — it is shown only once">
        The plaintext is never stored and cannot be retrieved later; if it is lost, revoke this key and create a new one.
      </Banner>
      <div className="key-reveal-row">
        <span className="key-reveal-slot">SCIM key</span>
        <code className="key-reveal-value">{plaintext}</code>
        <Button size="small" onClick={copy}>{copied ? 'Copied' : 'Copy'}</Button>
      </div>
      <div className="form-actions">
        <Button variant="primary" onClick={onDone}>Done</Button>
      </div>
    </div>
  );
}

// The create-key dialog: description (required) + optional expiration +
// optional mapping-set attachment.
function CreateKeyDialog({onClose, onCreated}) {
  const [description, setDescription] = useState('');
  const [expiresLocal, setExpiresLocal] = useState('');
  const [mappingGroupId, setMappingGroupId] = useState(0);
  const [mappings, setMappings] = useState([]);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  useEffect(() => {
    const controller = new AbortController();
    apiFetch('/api/scim/mappings', {signal: controller.signal})
      .then(jsonOrThrow)
      .then(data => setMappings(Array.isArray(data) ? data : []))
      .catch(() => {});
    return () => controller.abort();
  }, []);

  async function submit() {
    setError('');
    if (!description.trim()) {
      setError('A description is required (1-200 characters).');
      return;
    }
    const expiresAt = fromLocalInput(expiresLocal);
    if (expiresLocal && !expiresAt) {
      setError('Expiration must be a valid date and time.');
      return;
    }
    if (expiresAt && new Date(expiresAt) <= new Date()) {
      setError('Expiration must be in the future.');
      return;
    }
    setSubmitting(true);
    try {
      const body = {description: description.trim()};
      if (expiresAt) body.expiresAt = expiresAt;
      if (mappingGroupId) body.mappingGroupId = mappingGroupId;
      const result = await jsonOrThrow(await apiFetch('/api/scim/keys', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body),
      }));
      onCreated(result);
    } catch (reason) {
      setError(reason.message);
      setSubmitting(false);
    }
  }

  return (
    <Dialog
      title="New SCIM key"
      subtitle="Mint a connector key for the /scim/v2 surface. The plaintext is shown exactly once."
      width="medium"
      onClose={onClose}
      footerButtons={[
        {content: 'Cancel', buttonType: 'default', onClick: onClose},
        {content: submitting ? 'Creating…' : 'Create key', buttonType: 'primary', autoFocus: true, disabled: submitting, onClick: submit},
      ]}
    >
      <Dialog.Body>
        {error && <Banner variant="critical" title={error} onDismiss={() => setError('')} />}
        <div className="field">
          <label htmlFor="scim-key-description">Description</label>
          <TextInput
            id="scim-key-description"
            value={description}
            onChange={event => setDescription(event.target.value)}
            placeholder="e.g. Keycloak connector (production)"
            required
          />
          <span className="field-hint">Which connector / environment this key belongs to.</span>
        </div>
        <div className="field">
          <label htmlFor="scim-key-mapping">Mapping set <span className="optional">(optional)</span></label>
          <SelectPicker
            id="scim-key-mapping"
            value={mappingGroupId}
            onChange={event => setMappingGroupId(Number(event.target.value) || 0)}
            options={[
              {value: 0, label: 'None — group names become role names'},
              ...mappings.map(mapping => ({value: Number(mappingId(mapping)), label: mappingName(mapping) || '(unnamed)'})),
            ]}
            placeholder="None — group names become role names"
          />
          <span className="field-hint">Attach a mapping set to translate this connector&apos;s group names into roles. None = group names are used as role names directly.</span>
        </div>
        <div className="field">
          <label htmlFor="scim-key-expires">Expiration <span className="optional">(optional)</span></label>
          <TextInput
            id="scim-key-expires"
            type="datetime-local"
            value={expiresLocal}
            onChange={event => setExpiresLocal(event.target.value)}
          />
          <span className="field-hint">Leave empty for a key that never expires. A key is valid until revocation or expiration.</span>
        </div>
      </Dialog.Body>
    </Dialog>
  );
}

export default function ScimKeys({mappingRevision = 0}) {
  const {can} = usePermissions();
  const [keys, setKeys] = useState(null);
  // Mapping sets by id, so a key's attachment renders as its NAME (not the
  // numeric id). Best-effort: a failed fetch leaves ids unresolved.
  const [mappingNames, setMappingNames] = useState({});
  const [loadError, setLoadError] = useState('');
  const [actionError, setActionError] = useState('');
  const [createOpen, setCreateOpen] = useState(false);
  // The freshly-created plaintext, shown exactly once.
  const [revealed, setRevealed] = useState(null);

  const load = useCallback(async () => {
    try {
      const data = await jsonOrThrow(await apiFetch('/api/scim/keys'));
      setKeys(Array.isArray(data) ? data : []);
      setLoadError('');
    } catch (reason) {
      setLoadError(reason.message);
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    apiFetch('/api/scim/keys', {signal: controller.signal})
      .then(jsonOrThrow)
      .then(data => {
        setKeys(Array.isArray(data) ? data : []);
        setLoadError('');
      })
      .catch(reason => {
        if (reason.name !== 'AbortError') setLoadError(reason.message);
      });
    apiFetch('/api/scim/mappings', {signal: controller.signal})
      .then(jsonOrThrow)
      .then(data => {
        const names = {};
        for (const mapping of Array.isArray(data) ? data : []) {
          names[String(mappingId(mapping))] = mappingName(mapping) || '(unnamed)';
        }
        setMappingNames(names);
      })
      .catch(() => {});
    return () => controller.abort();
  }, [mappingRevision]);

  if (revealed) {
    return <KeyReveal plaintext={revealed} onDone={() => { setRevealed(null); load(); }} />;
  }

  if (!can(PERM_VIEW)) {
    return (
      <div className="auth-row">
        <span className="pipeline-icon"><KeyIcon size={16} /></span>
        <div className="auth-main">
          <strong>SCIM keys</strong>
          <div className="source-meta">
            <span className="source-credential">You do not have permission to view SCIM keys (<code>scim-keys.can-view</code>).</span>
          </div>
        </div>
      </div>
    );
  }

  const activeCount = (keys || []).filter(key => !keyRevoked(key)).length;

  return (
    <>
      <div className="section-heading">
        <h2>SCIM keys</h2>
        {can(PERM_CREATE) && (
          <Button variant="primary" leadingVisual={PlusIcon} onClick={() => setCreateOpen(true)}>
            New key
          </Button>
        )}
      </div>
      <Banner variant="info" title="Connector keys for /scim/v2">
        A key authenticates a corporate SCIM connector against the IdP&apos;s <code>/scim/v2</code> surface. The plaintext is shown only at creation; afterwards only the 8-character prefix identifies it. At most five non-revoked keys exist at a time.
      </Banner>
      {actionError && <Banner variant="critical" title={actionError} onDismiss={() => setActionError('')} />}
      {loadError && <div className="message error"><strong>Unable to load SCIM keys.</strong><span>{loadError}</span></div>}
      {!loadError && keys === null && <div className="message">Loading SCIM keys...</div>}
      {keys !== null && keys.length === 0 && (
        <div className="auth-row">
          <span className="pipeline-icon"><KeyIcon size={16} /></span>
          <div className="auth-main">
            <strong>No SCIM keys yet</strong>
            <div className="source-meta">
              <span className="source-credential">Create a key to let a connector push users and groups into Cdrom.</span>
            </div>
          </div>
        </div>
      )}
      {keys !== null && keys.length > 0 && (
        <section className="pipeline-list" aria-live="polite">
          {keys.map(key => {
            const revoked = keyRevoked(key);
            const expired = !revoked && keyExpiresAt(key) && new Date(keyExpiresAt(key)) <= new Date();
            const id = keyId(key);
            return (
              <div className="auth-row row-linked" key={id}>
                <span className="pipeline-icon"><KeyIcon size={16} /></span>
                <div className="auth-main">
                  <strong>
                    <a
                      className="stretch-link"
                      href={`/auth/scim/${encodeURIComponent(id)}`}
                      onClick={event => {
                        if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                        event.preventDefault();
                        navigate({page: 'auth', view: 'scim-detail', id});
                      }}
                    >
                      {keyDescription(key) || '(no description)'}
                    </a>
                    {revoked && <span className="scim-badge scim-badge-revoked">Revoked</span>}
                    {!revoked && expired && <span className="scim-badge scim-badge-expired">Expired</span>}
                    {!revoked && !expired && <span className="scim-badge scim-badge-active">Active</span>}
                  </strong>
                  <div className="source-meta">
                    {keyPrefix(key) && <span className="source-credential">Prefix: <code className="scim-prefix">{keyPrefix(key)}…</code></span>}
                    {keyCreatedBy(key) && <span className="source-credential">Created by <code>{keyCreatedBy(key)}</code></span>}
                    {keyCreatedAt(key) && <span className="source-credential">Created {formatDate(keyCreatedAt(key))}</span>}
                    {keyExpiresAt(key) && <span className="source-credential">Expires {formatDate(keyExpiresAt(key))}</span>}
                    {keyLastUsedAt(key) && <span className="source-credential">Last used {formatDate(keyLastUsedAt(key))}</span>}
                    {revoked && keyRevokedAt(key) && <span className="source-credential">Revoked {formatDate(keyRevokedAt(key))}</span>}
                    {!revoked && !keyExpiresAt(key) && <span className="source-credential">No expiration</span>}
                    {keyMappingGroupId(key) && <span className="source-credential">Mapping set: <code>{mappingNames[String(keyMappingGroupId(key))] || keyMappingGroupId(key)}</code></span>}
                    {!keyMappingGroupId(key) && <span className="source-credential">No mapping set (group names = roles)</span>}
                  </div>
                </div>
              </div>
            );
          })}
        </section>
      )}
      {activeCount >= 5 && (
        <p className="field-hint">The pool is at capacity (five non-revoked keys). Revoke one before creating another.</p>
      )}
      {createOpen && (
        <CreateKeyDialog
          onClose={() => setCreateOpen(false)}
          onCreated={result => {
            setCreateOpen(false);
            setRevealed(field(result, 'plaintext', 'Plaintext') || '');
          }}
        />
      )}
    </>
  );
}
