import React, {useEffect, useState} from 'react';
import {Banner, Button, Select, TextInput} from '@primer/react';
import {GitPullRequestIcon, SyncIcon, TrashIcon} from '@primer/octicons-react';

// A pipeline's source (F-21.5.1): where its definition is pulled from. The
// source is always tied to ONE pipeline, so it is managed from the pipeline
// page (per-pipeline panel), not a standalone page. The API surface:
// GET /api/pipelines/{id}/source (404 when none is attached),
// POST /api/pipelines/{id}/source (attach/replace),
// DELETE /api/pipelines/{id}/source (detach),
// POST /api/pipelines/{id}/source/refresh (manual sync).

const KINDS = [
  {value: 'git', label: 'Git repository'},
  {value: 'http', label: 'HTTP URL'},
  {value: 'file', label: 'File path'},
];

const REFERENCE_PLACEHOLDERS = {
  git: 'e.g. github.com/org/repo@main[pipelines/app.yaml]',
  http: 'e.g. https://example.com/pipelines/app.yaml',
  file: 'e.g. /srv/pipelines/app.yaml',
};

// The reference is stored as `<type>:<spec>` (F-21.2); the type is implied by
// the kind, so the user types only the spec and the prefix is added here.
// An existing reference that already carries the prefix is shown as-is.
function stripTypePrefix(reference, kind) {
  const prefix = `${kind}:`;
  return reference.startsWith(prefix) ? reference.slice(prefix.length) : reference;
}

function withTypePrefix(reference, kind) {
  const trimmed = reference.trim();
  return trimmed.startsWith(`${kind}:`) ? trimmed : `${kind}:${trimmed}`;
}

// Client-side validation mirroring the fetcher's reference parser
// (internal/sourceref): an http spec must be a full http(s) URL; a git spec
// must carry the branch separator '@' and the file path in brackets
// (<repo>@<branch>[<path>]). Returns an error message, or '' when valid.
function validateReference(spec, kind) {
  if (kind === 'http' && !/^https?:\/\//i.test(spec)) {
    return 'An HTTP source must start with http:// or https://.';
  }
  if (kind === 'git') {
    const at = spec.indexOf('@');
    if (at < 1) {
      return 'A git reference must include the branch, e.g. github.com/org/repo@main[pipelines/app.yaml].';
    }
    const rest = spec.slice(at + 1);
    const open = rest.indexOf('[');
    if (open < 0) {
      return 'A git reference must end with the file path in brackets, e.g. github.com/org/repo@main[pipelines/app.yaml].';
    }
    if (!rest.endsWith(']') || rest.indexOf(']', open) !== rest.length - 1) {
      return 'A git reference must end with the closing bracket, e.g. github.com/org/repo@main[pipelines/app.yaml].';
    }
  }
  return '';
}

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase, e.g. PipelineId, LastError)
// while hand-written JSON uses snake_case. Read either.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

const sourceKind = source => field(source, 'kind', 'Kind');
const sourceReference = source => field(source, 'reference', 'Reference');
const sourceCredential = source => field(source, 'credential', 'Credential');
const sourceState = source => field(source, 'state', 'State');
const stateLastError = state => field(state, 'lastError', 'LastError', 'last_error');
const stateLastSyncedAt = state => field(state, 'lastSyncedAt', 'LastSyncedAt', 'last_synced_at');

// Timestamps arrive as protobuf JSON ({seconds, nanos}) or as strings.
function formatTime(value) {
  if (!value) return 'Never synced';
  if (typeof value === 'object' && typeof value.seconds === 'number') {
    return new Date(value.seconds * 1000).toLocaleString();
  }
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? 'Never synced' : date.toLocaleString();
}

function SourceForm({pipelineId, existing, onSaved, onCancel}) {
  const [kind, setKind] = useState(existing ? sourceKind(existing) : 'git');
  const [reference, setReference] = useState(existing ? stripTypePrefix(sourceReference(existing), sourceKind(existing)) : '');
  const [credential, setCredential] = useState(existing ? sourceCredential(existing) || '' : '');
  const [credentials, setCredentials] = useState([]);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  // The credential choices are the stored source credentials (F-21.3); a
  // failure to list them is non-fatal (the field falls back to free text).
  useEffect(() => {
    const controller = new AbortController();
    fetch('/api/source-credentials', {signal: controller.signal})
      .then(response => (response.ok ? response.json() : []))
      .then(data => setCredentials(Array.isArray(data) ? data : []))
      .catch(() => {});
    return () => controller.abort();
  }, []);

  async function submit(event) {
    event.preventDefault();
    setError('');
    const trimmedReference = reference.trim();
    if (!trimmedReference) {
      setError('A source reference is required.');
      return;
    }
    const invalid = validateReference(trimmedReference, kind);
    if (invalid) {
      setError(invalid);
      return;
    }
    setSubmitting(true);
    try {
      const response = await fetch(`/api/pipelines/${pipelineId}/source`, {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({kind, reference: withTypePrefix(trimmedReference, kind), credential: credential.trim() || undefined}),
      });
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
    <form className="source-form" onSubmit={submit}>
      <div className="source-form-heading">
        <strong>{existing ? 'Edit source' : 'Attach source'}</strong>
        <Button size="small" onClick={onCancel} disabled={submitting}>Cancel</Button>
      </div>

      {error && <Banner variant="critical" title={error} onDismiss={() => setError("")}/>}

      <div className="field">
        <label htmlFor={`source-kind-${pipelineId}`}>Kind</label>
        <Select id={`source-kind-${pipelineId}`} value={kind} onChange={event => setKind(event.target.value)}>
          {KINDS.map(option => <option key={option.value} value={option.value}>{option.label}</option>)}
        </Select>
      </div>

      <div className="field">
        <label htmlFor={`source-reference-${pipelineId}`}>Reference</label>
        <TextInput
          id={`source-reference-${pipelineId}`}
          value={reference}
          onChange={event => setReference(event.target.value)}
          placeholder={REFERENCE_PLACEHOLDERS[kind]}
          required
        />
        <span className="field-hint">The locator naming the definition file to fetch; the &lt;type&gt;: prefix is added automatically.</span>
      </div>

      <div className="field">
        <label htmlFor={`source-credential-${pipelineId}`}>Credential <span className="optional">(optional)</span></label>
        <Select
          id={`source-credential-${pipelineId}`}
          value={credential}
          onChange={event => setCredential(event.target.value)}
        >
          <option value="">None (public source)</option>
          {credentials.map(cred => (
            <option key={cred.name ?? cred.Name} value={cred.name ?? cred.Name}>
              {cred.name ?? cred.Name}{cred.kind ?? cred.Kind ? ` (${cred.kind ?? cred.Kind})` : ''}
            </option>
          ))}
        </Select>
        <span className="field-hint">A named source credential for private sources; None means the source is public.</span>
      </div>

      <div className="form-actions">
        <Button type="submit" variant="primary" size="small" disabled={submitting}>
          {submitting ? 'Saving…' : existing ? 'Save source' : 'Attach source'}
        </Button>
      </div>
    </form>
  );
}

// PipelineSource is one pipeline's source panel: the attached source (kind,
// reference, credential, last sync state) with Sync / Edit / Detach actions,
// or the attach form when none is attached. `source` is the joined list entry
// from GET /api/pipeline-sources (or null); `onChange` re-fetches the list.
function PipelineSource({pipelineId, source, onChange}) {
  const [editing, setEditing] = useState(false);
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');

  async function detach() {
    setBusy('detach');
    setError('');
    try {
      const response = await fetch(`/api/pipelines/${pipelineId}/source`, {method: 'DELETE'});
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setEditing(false);
      onChange();
    } catch (reason) {
      setError(reason.message);
    } finally {
      setBusy('');
    }
  }

  async function sync() {
    setBusy('sync');
    setError('');
    try {
      const response = await fetch(`/api/pipelines/${pipelineId}/source/refresh`, {method: 'POST'});
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      onChange();
    } catch (reason) {
      setError(reason.message);
    } finally {
      setBusy('');
    }
  }

  if (editing) {
    return (
      <SourceForm
        pipelineId={pipelineId}
        existing={source}
        onSaved={() => {
          setEditing(false);
          onChange();
        }}
        onCancel={() => setEditing(false)}
      />
    );
  }

  if (!source) {
    return (
      <div className="source-panel source-panel-empty">
        <span className="source-empty-text">
          <GitPullRequestIcon size={14} /> No source attached — this pipeline's definition is authored in the UI.
        </span>
        <Button size="small" onClick={() => setEditing(true)}>Attach source</Button>
      </div>
    );
  }

  const state = sourceState(source) || {};
  const lastError = stateLastError(state);
  const failed = Boolean(lastError);

  return (
    <div className="source-panel">
      {error && <Banner variant="critical" title={error} onDismiss={() => setError("")}/>}
      <div className="source-panel-main">
        <div className="source-meta">
          <span className={`kind-chip kind-${sourceKind(source)}`}>{sourceKind(source)}</span>
          <span className="source-reference" title={sourceReference(source)}>
            {stripTypePrefix(sourceReference(source), sourceKind(source))}
          </span>
          {sourceCredential(source) && <span className="source-credential">credential: {sourceCredential(source)}</span>}
          <span className={failed ? 'source-error' : 'source-synced'}>
            {failed ? `Sync error: ${lastError}` : `Last synced ${formatTime(stateLastSyncedAt(state))}`}
          </span>
        </div>
      </div>
      <div className="source-actions">
        <Button size="small" leadingVisual={SyncIcon} disabled={busy === 'sync'} onClick={sync}>
          {busy === 'sync' ? 'Syncing…' : 'Sync now'}
        </Button>
        <Button size="small" onClick={() => setEditing(true)}>Edit</Button>
        <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={busy === 'detach'} onClick={detach}>
          {busy === 'detach' ? 'Detaching…' : 'Detach'}
        </Button>
      </div>
    </div>
  );
}

export {PipelineSource, formatTime};