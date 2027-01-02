import React, {useEffect, useState} from 'react';
import {Banner, Button, Dialog, TextInput} from '@primer/react';
import {TrashIcon} from '@primer/octicons-react';
import {apiFetch} from '../lib/session';
import {navigate} from '../lib/router';
import {usePermissions} from '../lib/permissions';
import {SelectPicker} from '../components/SelectPicker';
import {mappingId, mappingName} from './ScimMappings';
import {
  PERM_DELETE, PERM_EDIT, PERM_REINSTATE, PERM_REVOKE, PERM_VIEW,
  formatDate, fromLocalInput, jsonOrThrow, keyCreatedAt, keyCreatedBy,
  keyDescription, keyExpiresAt, keyId, keyLastUsedAt, keyPrefix, keyRevoked,
  keyRevokedAt, toLocalInput,
} from './ScimKeys';

// The SCIM key DETAIL page (F-28.2): one key's metadata (editable
// description / expiration / mapping-set attachment), its lifecycle facts,
// and the Danger zone — revoke / reinstate / delete, each behind a
// confirmation dialog. Reached from the SCIM list at /auth/scim/<id>.

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

function DangerCard({title, text, label, busyLabel, busy, variant, leadingVisual, onClick}) {
  return (
    <div className="danger-zone-card">
      <div className="danger-zone-card-body">
        <h3 className="danger-zone-card-title">{title}</h3>
        <p className="danger-zone-card-text">{text}</p>
      </div>
      <div className="danger-zone-card-action">
        <Button size="small" variant={variant} leadingVisual={leadingVisual} disabled={busy} onClick={onClick}>
          {busy ? busyLabel : label}
        </Button>
      </div>
    </div>
  );
}

const CONFIRM_COPY = {
  revoke: {
    title: 'Revoke SCIM key',
    button: 'Revoke',
    subtitle: key => `${keyDescription(key) || '(no description)'} (${keyPrefix(key)}…) stops working immediately. It can be reinstated for 24 hours.`,
    body: 'Revoking is instant — the connector\'s next request will be rejected. The key can be reinstated within 24 hours, then it is pruned.',
  },
  reinstate: {
    title: 'Reinstate SCIM key',
    button: 'Reinstate',
    subtitle: key => `Reinstate ${keyDescription(key) || '(no description)'} (${keyPrefix(key)}…)? It starts working again immediately.`,
    body: 'The key is valid again until its expiration (if any) or the next revocation.',
  },
  delete: {
    title: 'Delete SCIM key',
    button: 'Delete',
    subtitle: key => `Delete ${keyDescription(key) || '(no description)'} (${keyPrefix(key)}…)? This cannot be undone.`,
    body: 'The key is removed outright — no reinstate window. The audit trail keeps its history.',
  },
};

export default function ScimKeyDetail({id}) {
  const {can} = usePermissions();
  const [scimKey, setScimKey] = useState(null);
  const [loadError, setLoadError] = useState('');
  const [description, setDescription] = useState('');
  const [expiresLocal, setExpiresLocal] = useState('');
  const [mappingGroupId, setMappingGroupId] = useState(0);
  const [mappings, setMappings] = useState([]);
  const [saving, setSaving] = useState(false);
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');
  const [confirmAction, setConfirmAction] = useState(null);

  useEffect(() => {
    const controller = new AbortController();
    apiFetch(`/api/scim/keys/${encodeURIComponent(id)}`, {signal: controller.signal})
      .then(jsonOrThrow)
      .then(data => {
        setScimKey(data);
        setDescription(keyDescription(data));
        setExpiresLocal(toLocalInput(keyExpiresAt(data)));
        setMappingGroupId(Number(field(data, 'mapping_group_id', 'mappingGroupId', 'MappingGroupId')) || 0);
      })
      .catch(reason => {
        if (reason.name !== 'AbortError') setLoadError(reason.message);
      });
    return () => controller.abort();
  }, [id]);

  useEffect(() => {
    const controller = new AbortController();
    apiFetch('/api/scim/mappings', {signal: controller.signal})
      .then(jsonOrThrow)
      .then(data => setMappings(Array.isArray(data) ? data : []))
      .catch(() => {});
    return () => controller.abort();
  }, []);

  async function saveMetadata(event) {
    event.preventDefault();
    setSaving(true);
    setError('');
    if (!description.trim()) {
      setError('A description is required (1-200 characters).');
      setSaving(false);
      return;
    }
    const expiresAt = fromLocalInput(expiresLocal);
    if (expiresLocal && !expiresAt) {
      setError('Expiration must be a valid date and time.');
      setSaving(false);
      return;
    }
    if (expiresAt && new Date(expiresAt) <= new Date()) {
      setError('Expiration must be in the future.');
      setSaving(false);
      return;
    }
    try {
      const body = {description: description.trim(), expiresAt, mappingGroupId: mappingGroupId || null};
      setScimKey(await jsonOrThrow(await apiFetch(`/api/scim/keys/${encodeURIComponent(id)}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body),
      })));
    } catch (reason) {
      setError(reason.message);
    } finally {
      setSaving(false);
    }
  }

  async function lifecycle(action) {
    setBusy(action);
    setError('');
    try {
      const path = action === 'delete'
        ? `/api/scim/keys/${encodeURIComponent(id)}`
        : `/api/scim/keys/${encodeURIComponent(id)}/${action}`;
      const method = action === 'delete' ? 'DELETE' : 'POST';
      const result = await jsonOrThrow(await apiFetch(path, {method}));
      if (action === 'delete') {
        navigate({page: 'auth', view: 'scim'});
        return;
      }
      setScimKey(result);
    } catch (reason) {
      setError(reason.message);
    } finally {
      setBusy('');
    }
  }

  if (loadError) {
    return (
      <>
        <div className="page-heading">
          <div>
            <div className="eyebrow">ADMIN / AUTHENTICATION / SCIM</div>
            <h1>SCIM key</h1>
          </div>
          <Button onClick={() => navigate({page: 'auth', view: 'scim'})}>Back</Button>
        </div>
        <div className="message error"><strong>Unable to load the SCIM key.</strong><span>{loadError}</span></div>
      </>
    );
  }

  if (!scimKey) {
    return <div className="message">Loading SCIM key...</div>;
  }

  const revoked = keyRevoked(scimKey);
  const expired = !revoked && keyExpiresAt(scimKey) && new Date(keyExpiresAt(scimKey)) <= new Date();
  const editable = !revoked && can(PERM_EDIT);
  const copy = confirmAction ? CONFIRM_COPY[confirmAction] : null;

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / AUTHENTICATION / SCIM</div>
          <h1>{keyDescription(scimKey) || '(no description)'}</h1>
          <p className="subtitle">
            {revoked ? 'Revoked' : expired ? 'Expired' : 'Active'}
            {keyCreatedBy(scimKey) ? ` · created by ${keyCreatedBy(scimKey)}` : ''}
            {keyCreatedAt(scimKey) ? ` · created ${formatDate(keyCreatedAt(scimKey))}` : ''}
          </p>
        </div>
        <div className="heading-actions">
          <Button onClick={() => navigate({page: 'auth', view: 'scim'})}>Back</Button>
        </div>
      </div>

      {error && <Banner variant="critical" title={error} onDismiss={() => setError('')} />}

      <div className="section-heading"><h2>Key</h2></div>
      <section className="pipeline-list" aria-live="polite">
        <div className="auth-row">
          <div className="auth-main">
            <strong>Prefix</strong>
            <div className="source-meta">
              <span className="source-credential">Recognition prefix: <code className="scim-prefix">{keyPrefix(scimKey)}…</code></span>
              <span className="source-credential">The plaintext is never shown again — only this 8-character prefix identifies the key.</span>
            </div>
          </div>
        </div>
        <div className="auth-row">
          <div className="auth-main">
            <strong>Lifecycle</strong>
            <div className="source-meta">
              {keyExpiresAt(scimKey)
                ? <span className="source-credential">Expires {formatDate(keyExpiresAt(scimKey))}</span>
                : <span className="source-credential">No expiration</span>}
              {keyLastUsedAt(scimKey) && <span className="source-credential">Last used {formatDate(keyLastUsedAt(scimKey))}</span>}
              {revoked && keyRevokedAt(scimKey) && <span className="source-credential">Revoked {formatDate(keyRevokedAt(scimKey))}</span>}
              {!revoked && !keyLastUsedAt(scimKey) && <span className="source-credential">Never used</span>}
            </div>
          </div>
        </div>
      </section>

      <form className="create-form" onSubmit={saveMetadata}>
        <div className="section-heading settings-section-heading"><h2>Edit key</h2></div>
        <div className="field">
          <label htmlFor="scim-key-detail-description">Description</label>
          <TextInput
            id="scim-key-detail-description"
            value={description}
            onChange={event => setDescription(event.target.value)}
            disabled={!editable}
            required
          />
        </div>
        <div className="field">
          <label htmlFor="scim-key-detail-mapping">Mapping set <span className="optional">(optional)</span></label>
          <SelectPicker
            id="scim-key-detail-mapping"
            value={mappingGroupId}
            onChange={event => setMappingGroupId(Number(event.target.value) || 0)}
            disabled={!editable}
            options={[
              {value: 0, label: 'None — group names become role names'},
              ...mappings.map(mapping => ({value: Number(mappingId(mapping)), label: mappingName(mapping) || '(unnamed)'})),
            ]}
            placeholder="None — group names become role names"
          />
          <span className="field-hint">Attach a mapping set to translate this connector&apos;s group names into roles. None = group names are used as role names directly.</span>
        </div>
        <div className="field">
          <label htmlFor="scim-key-detail-expires">Expiration <span className="optional">(optional)</span></label>
          <TextInput
            id="scim-key-detail-expires"
            type="datetime-local"
            value={expiresLocal}
            onChange={event => setExpiresLocal(event.target.value)}
            disabled={!editable}
          />
          <span className="field-hint">
            {revoked
              ? 'Revoked keys cannot be edited — reinstate the key first.'
              : 'Clear the field to remove the expiration.'}
          </span>
        </div>
        {editable && (
          <div className="form-actions">
            <Button type="submit" variant="primary" disabled={saving}>
              {saving ? 'Saving…' : 'Save changes'}
            </Button>
          </div>
        )}
      </form>

      <div className="danger-zone">
        <h2 className="danger-zone-heading">Danger</h2>
        {!revoked && can(PERM_REVOKE) && (
          <DangerCard
            title="Revoke key"
            text="Stop the key working immediately. It can be reinstated for 24 hours."
            label="Revoke"
            busyLabel="Revoking…"
            busy={busy === 'revoke'}
            variant="danger"
            onClick={() => setConfirmAction('revoke')}
          />
        )}
        {revoked && can(PERM_REINSTATE) && (
          <DangerCard
            title="Reinstate key"
            text="Recover an accidental revocation while the 24-hour window lasts."
            label="Reinstate"
            busyLabel="Reinstating…"
            busy={busy === 'reinstate'}
            onClick={() => setConfirmAction('reinstate')}
          />
        )}
        {can(PERM_DELETE) && (
          <DangerCard
            title="Delete key"
            text="Remove the key outright. Permanent — no reinstate window."
            label="Delete"
            busyLabel="Deleting…"
            busy={busy === 'delete'}
            variant="danger"
            leadingVisual={TrashIcon}
            onClick={() => setConfirmAction('delete')}
          />
        )}
      </div>

      {confirmAction && copy && (
        <Dialog
          title={copy.title}
          subtitle={copy.subtitle(scimKey)}
          width="medium"
          onClose={() => setConfirmAction(null)}
          footerButtons={[
            {content: 'Cancel', buttonType: 'default', onClick: () => setConfirmAction(null)},
            {
              content: busy === confirmAction ? 'Working…' : copy.button,
              buttonType: confirmAction === 'reinstate' ? 'primary' : 'danger',
              autoFocus: true,
              disabled: !!busy,
              onClick: () => {
                const action = confirmAction;
                setConfirmAction(null);
                lifecycle(action);
              },
            },
          ]}
        >
          <Dialog.Body>
            <p className="danger-zone-card-text">{copy.body}</p>
          </Dialog.Body>
        </Dialog>
      )}
    </>
  );
}
