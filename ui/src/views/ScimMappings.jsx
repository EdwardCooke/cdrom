import React, {useCallback, useEffect, useState} from 'react';
import {Banner, Button, Dialog, TextInput} from '@primer/react';
import {LinkIcon, PlusIcon, TrashIcon} from '@primer/octicons-react';
import {apiFetch} from '../lib/session';
import {usePermissions} from '../lib/permissions';
import {jsonOrThrow, formatDate} from './ScimKeys';

// SCIM mapping groups (F-28.5): named, data-driven translation tables from
// incoming SCIM group displayNames to Cdrom roles. A SCIM key attaches to one set; an unattached key uses group
// names as role names directly. Sets are edited wholesale (the entry list
// is the whole truth) and deleting a set detaches its keys.
//
// Rendered inside the SCIM tab of the Authentication view, below the key
// pool. The API marshals protobuf messages with encoding/json, so proto
// fields arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

export const MAP_PERM_VIEW = 'scim-mappings.can-view';
export const MAP_PERM_CREATE = 'scim-mappings.can-create';
export const MAP_PERM_EDIT = 'scim-mappings.can-edit';
export const MAP_PERM_DELETE = 'scim-mappings.can-delete';

export const mappingId = mapping => field(mapping, 'identifier', 'Identifier') || '';
export const mappingName = mapping => field(mapping, 'name', 'Name') || '';
export const mappingDescription = mapping => field(mapping, 'description', 'Description') || '';
export const mappingEntries = mapping => {
  const entries = field(mapping, 'entries', 'Entries');
  return Array.isArray(entries) ? entries : [];
};
export const mappingCreatedAt = mapping => field(mapping, 'created_at', 'createdAt', 'CreatedAt') || '';

const entryGroupNames = entry => {
  const names = field(entry, 'group_names', 'groupNames', 'GroupNames');
  if (Array.isArray(names)) return names.filter(Boolean);
  const single = field(entry, 'group_name', 'groupName', 'GroupName');
  return single ? [single] : [];
};
const entryTargets = entry => {
  const targets = field(entry, 'targets', 'Targets');
  if (Array.isArray(targets)) return targets.filter(Boolean);
  const single = field(entry, 'target', 'Target');
  return single ? [single] : [];
};

// ChipList edits a string LIST as removable chips + an add input (Enter or
// comma commits; duplicates ignored). Used for both group names and
// targets on a mapping rule.
function ChipList({label, values, onChange, placeholder, ariaLabel, suggestionListId}) {
  const [draft, setDraft] = useState('');
  function commit() {
    const value = draft.trim();
    if (value && !values.includes(value)) onChange([...values, value]);
    setDraft('');
  }
  return (
    <div className="chip-list">
      {values.map(value => (
        <span className="chip" key={value}>
          <code>{value}</code>
          <button type="button" aria-label={`Remove ${value}`} onClick={() => onChange(values.filter(v => v !== value))}>×</button>
        </span>
      ))}
      <input
        className="chip-input"
        aria-label={ariaLabel || label}
        value={draft}
        placeholder={placeholder}
        list={suggestionListId || undefined}
        onChange={event => setDraft(event.target.value)}
        onKeyDown={event => {
          if (event.key === 'Enter' || event.key === ',') {
            event.preventDefault();
            commit();
          }
        }}
        onBlur={commit}
      />
    </div>
  );
}

// Load the role catalog for the target suggestions.
async function loadRoles(signal) {
  try {
    const response = await apiFetch('/api/roles', {signal});
    if (!response.ok) return [];
    const data = await response.json();
    return Array.isArray(data) ? data : [];
  } catch {
    return [];
  }
}

// The mapping-set EDITOR: create (existing=null) or replace-wholesale edit.
// Each rule maps MULTIPLE group names to MULTIPLE role targets (cartesian
// product on save). A set needs at least one rule with at least one group
// name and one target.
function MappingEditor({existing, canDelete, onClose, onSaved, onDeleteRequest}) {
  const [name, setName] = useState(existing ? mappingName(existing) : '');
  const [description, setDescription] = useState(existing ? mappingDescription(existing) : '');
  const [entries, setEntries] = useState(
    existing && mappingEntries(existing).length > 0
      ? mappingEntries(existing).map(entry => ({groupNames: entryGroupNames(entry), targets: entryTargets(entry)}))
      : [{groupNames: [], targets: []}],
  );
  const [roles, setRoles] = useState([]);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  useEffect(() => {
    const controller = new AbortController();
    loadRoles(controller.signal).then(setRoles);
    return () => controller.abort();
  }, []);

  function setEntry(index, patch) {
    setEntries(current => current.map((entry, i) => (i === index ? {...entry, ...patch} : entry)));
  }

  async function submit() {
    setError('');
    if (!name.trim()) {
      setError('A name is required (1-200 characters).');
      return;
    }
    const cleaned = entries
      .map(entry => ({
        group_names: [...new Set(entry.groupNames.map(name => name.trim()).filter(Boolean))],
        targets: [...new Set(entry.targets.map(target => target.trim()).filter(Boolean))],
      }))
      .filter(entry => entry.group_names.length > 0 || entry.targets.length > 0);
    if (cleaned.length === 0) {
      setError('Add at least one translation.');
      return;
    }
    if (cleaned.some(entry => entry.group_names.length === 0 || entry.targets.length === 0)) {
      setError('Every rule needs at least one group name and one target.');
      return;
    }
    const pairs = new Set();
    for (const entry of cleaned) {
      for (const groupName of entry.group_names) {
        for (const target of entry.targets) {
          const pair = `${groupName}\u0000${target}`;
          if (pairs.has(pair)) {
            setError(`Duplicate pair: ${groupName} -> ${target}.`);
            return;
          }
          pairs.add(pair);
        }
      }
    }
    setSubmitting(true);
    try {
      const body = {name: name.trim(), description: description.trim(), entries: cleaned};
      const result = await jsonOrThrow(await apiFetch(
        existing ? `/api/scim/mappings/${encodeURIComponent(mappingId(existing))}` : '/api/scim/mappings',
        {method: existing ? 'PATCH' : 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)},
      ));
      onSaved(result);
    } catch (reason) {
      setError(reason.message);
      setSubmitting(false);
    }
  }

  // Target suggestions: catalogued role names. Chips accept free text too
  // (a typo is caught by the catalog check at derivation time), but the
  // datalist guides toward real names.
  const targetSuggestions = roles.map(role => field(role, 'name', 'Name')).filter(Boolean);

  return (
    <Dialog
      title={existing ? `Edit mapping set — ${mappingName(existing)}` : 'New SCIM mapping set'}
      subtitle="Incoming SCIM group names are translated through this set before becoming roles. Targets are role names."
      width="large"
      onClose={onClose}
      footerButtons={[
        {content: 'Cancel', buttonType: 'default', onClick: onClose},
        {content: submitting ? 'Saving…' : 'Save mapping set', buttonType: 'primary', autoFocus: true, disabled: submitting, onClick: submit},
      ]}
    >
      <Dialog.Body>
        {error && <Banner variant="critical" title={error} onDismiss={() => setError('')} />}
        <div className="field">
          <label htmlFor="scim-mapping-name">Name</label>
          <TextInput
            id="scim-mapping-name"
            value={name}
            onChange={event => setName(event.target.value)}
            placeholder="e.g. Corporate connector"
            required
          />
          <span className="field-hint">Unique label for this translation set.</span>
        </div>
        <div className="field">
          <label htmlFor="scim-mapping-description">Description <span className="optional">(optional)</span></label>
          <TextInput
            id="scim-mapping-description"
            value={description}
            onChange={event => setDescription(event.target.value)}
            placeholder="What this set is for"
          />
        </div>
        <div className="section-heading settings-section-heading"><h3>Translations</h3></div>
        <p className="field-hint">Each rule maps <strong>multiple group names</strong> to <strong>multiple role targets</strong> (every group × every target). Press Enter or comma to add a chip; click × to remove one.</p>
        <div className="mapping-entry-header" aria-hidden="true">
          <span>Group names</span>
          <span>Targets</span>
          <span />
        </div>
        {entries.map((entry, index) => (
          <div className="mapping-entry-row" key={index}>
            <div className="field mapping-entry-field">
              <ChipList
                label="Group names"
                ariaLabel={`Group names for rule ${index + 1}`}
                values={entry.groupNames}
                onChange={groupNames => setEntry(index, {groupNames})}
                placeholder="Add a group name…"
              />
            </div>
            <div className="field mapping-entry-field">
              <ChipList
                label="Targets"
                ariaLabel={`Targets for rule ${index + 1}`}
                values={entry.targets}
                onChange={targets => setEntry(index, {targets})}
                placeholder="Add a role name…"
                suggestionListId={targetSuggestions.length > 0 ? `mapping-target-suggestions-${index}` : undefined}
              />
              {targetSuggestions.length > 0 && (
                <datalist id={`mapping-target-suggestions-${index}`}>
                  {targetSuggestions.map(suggestion => <option key={suggestion} value={suggestion} />)}
                </datalist>
              )}
            </div>
            <Button
              size="small"
              variant="danger"
              leadingVisual={TrashIcon}
              aria-label={`Remove rule ${index + 1}`}
              disabled={entries.length <= 1}
              onClick={() => setEntries(current => current.filter((_, i) => i !== index))}
            />
          </div>
        ))}
        <Button size="small" leadingVisual={PlusIcon} onClick={() => setEntries(current => [...current, {groupNames: [], targets: []}])}>
          Add rule
        </Button>
        {existing && canDelete && (
          <div className="danger-zone">
            <h2 className="danger-zone-heading">Danger</h2>
            <div className="danger-zone-card">
              <div className="danger-zone-card-body">
                <div className="danger-zone-card-title">Delete mapping set</div>
                <p className="danger-zone-card-text">Removes the translations; attached keys become unattached (group names become role names).</p>
              </div>
              <div className="danger-zone-card-action">
                <Button size="small" variant="danger" disabled={submitting} onClick={onDeleteRequest}>
                  Delete
                </Button>
              </div>
            </div>
          </div>
        )}
      </Dialog.Body>
    </Dialog>
  );
}

export default function ScimMappings({onChanged}) {
  const {can} = usePermissions();
  const [mappings, setMappings] = useState(null);
  const [loadError, setLoadError] = useState('');
  const [editing, setEditing] = useState(undefined); // undefined = closed; null = new; object = edit
  const [deleteTarget, setDeleteTarget] = useState(null);
  const [deleting, setDeleting] = useState(false);
  const [actionError, setActionError] = useState('');

  const load = useCallback(async () => {
    try {
      const data = await jsonOrThrow(await apiFetch('/api/scim/mappings'));
      setMappings(Array.isArray(data) ? data : []);
      setLoadError('');
    } catch (reason) {
      setLoadError(reason.message);
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    apiFetch('/api/scim/mappings', {signal: controller.signal})
      .then(jsonOrThrow)
      .then(data => {
        setMappings(Array.isArray(data) ? data : []);
        setLoadError('');
      })
      .catch(reason => {
        if (reason.name !== 'AbortError') setLoadError(reason.message);
      });
    return () => controller.abort();
  }, []);

  if (!can(MAP_PERM_VIEW)) {
    return (
      <div className="auth-row">
        <span className="pipeline-icon"><LinkIcon size={16} /></span>
        <div className="auth-main">
          <strong>SCIM mapping groups</strong>
          <div className="source-meta">
            <span className="source-credential">You do not have permission to view SCIM mapping groups (<code>scim-mappings.can-view</code>).</span>
          </div>
        </div>
      </div>
    );
  }

  return (
    <>
      <div className="section-heading">
        <h2>SCIM mapping groups</h2>
        {can(MAP_PERM_CREATE) && (
          <Button variant="primary" leadingVisual={PlusIcon} onClick={() => setEditing(null)}>
            New mapping set
          </Button>
        )}
      </div>
      <Banner variant="info" title="Translate incoming groups into roles">
        A mapping set translates the group names a SCIM connector sends into Cdrom roles. Attach a set to a SCIM key to use it; keys with no set use group names as role names directly.
      </Banner>
      {actionError && <Banner variant="critical" title={actionError} onDismiss={() => setActionError('')} />}
      {loadError && <div className="message error"><strong>Unable to load SCIM mapping groups.</strong><span>{loadError}</span></div>}
      {!loadError && mappings === null && <div className="message">Loading SCIM mapping groups...</div>}
      {mappings !== null && mappings.length === 0 && (
        <div className="auth-row">
          <span className="pipeline-icon"><LinkIcon size={16} /></span>
          <div className="auth-main">
            <strong>No mapping sets yet</strong>
            <div className="source-meta">
              <span className="source-credential">Create a set to translate a connector&apos;s group names into roles, then attach it to a SCIM key.</span>
            </div>
          </div>
        </div>
      )}
      {mappings !== null && mappings.length > 0 && (
        <section className="pipeline-list" aria-live="polite">
          {mappings.map(mapping => {
            const id = mappingId(mapping);
            const entries = mappingEntries(mapping);
            const editable = can(MAP_PERM_EDIT);
            return (
              <div className={`auth-row${editable ? ' row-linked' : ''}`} key={id}>
                <span className="pipeline-icon"><LinkIcon size={16} /></span>
                <div className="auth-main">
                  {editable ? (
                    <strong>
                      <a
                        className="stretch-link"
                        href="#"
                        onClick={event => {
                          if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                          event.preventDefault();
                          setEditing(mapping);
                        }}
                      >
                        {mappingName(mapping) || '(unnamed)'}
                      </a>
                    </strong>
                  ) : (
                    <strong>{mappingName(mapping) || '(unnamed)'}</strong>
                  )}
                  <div className="source-meta">
                    {mappingDescription(mapping) && <span className="source-credential">{mappingDescription(mapping)}</span>}
                    <span className="source-credential">{entries.length} translation{entries.length === 1 ? '' : 's'}</span>
                    {mappingCreatedAt(mapping) && <span className="source-credential">Created {formatDate(mappingCreatedAt(mapping))}</span>}
                  </div>
                  {entries.length > 0 && (
                    <ul className="mapping-entry-list">
                      {entries.map((entry, index) => (
                        <li key={index}>
                          {entryGroupNames(entry).join(', ')} → {entryTargets(entry).join(', ')}
                        </li>
                      ))}
                    </ul>
                  )}
                </div>
              </div>
            );
          })}
        </section>
      )}
      {editing !== undefined && (
        <MappingEditor
          existing={editing}
          canDelete={can(MAP_PERM_DELETE)}
          onClose={() => setEditing(undefined)}
          onSaved={() => { setEditing(undefined); load(); if (typeof onChanged === 'function') onChanged(); }}
          onDeleteRequest={() => setDeleteTarget(editing)}
        />
      )}
      {deleteTarget && (
        <Dialog
          title="Delete mapping set"
          subtitle={`${mappingName(deleteTarget)} will be removed. Keys attached to it become unattached (group names become role names).`}
          width="medium"
          onClose={() => setDeleteTarget(null)}
          footerButtons={[
            {content: 'Cancel', buttonType: 'default', onClick: () => setDeleteTarget(null)},
            {
              content: deleting ? 'Deleting…' : 'Delete',
              buttonType: 'danger',
              autoFocus: true,
              disabled: deleting,
              onClick: async () => {
                setDeleting(true);
                setActionError('');
                try {
                  await jsonOrThrow(await apiFetch(`/api/scim/mappings/${encodeURIComponent(mappingId(deleteTarget))}`, {method: 'DELETE'}));
                  setDeleteTarget(null);
                  setEditing(undefined);
                  load();
                  if (typeof onChanged === 'function') onChanged();
                } catch (reason) {
                  setActionError(reason.message);
                } finally {
                  setDeleting(false);
                }
              },
            },
          ]}
        >
          <Dialog.Body>
            <p className="danger-zone-card-text">The translations disappear immediately; the next sync re-derives roles without them.</p>
          </Dialog.Body>
        </Dialog>
      )}
    </>
  );
}
