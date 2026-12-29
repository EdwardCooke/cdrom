import React, {useEffect, useState} from 'react';
import {Banner, Button, TextInput} from '@primer/react';
import {SelectPicker} from '../components/SelectPicker';
import {GitPullRequestIcon, SyncIcon, TrashIcon} from '@primer/octicons-react';
import {apiFetch} from '../lib/session';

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
const sourceCadence = source => field(source, 'cadence', 'Cadence');
const stateLastError = state => field(state, 'lastError', 'LastError', 'last_error');
const stateLastSyncedAt = state => field(state, 'lastSyncedAt', 'LastSyncedAt', 'last_synced_at');
const cadenceDeclaredInterval = cadence => field(cadence, 'declaredInterval', 'DeclaredInterval', 'declared_interval');
const cadenceDeclaredSchedule = cadence => field(cadence, 'declaredSchedule', 'DeclaredSchedule', 'declared_schedule');
const cadenceEffectiveInterval = cadence => field(cadence, 'effectiveInterval', 'EffectiveInterval', 'effective_interval');
const cadenceEffectiveSchedule = cadence => field(cadence, 'effectiveSchedule', 'EffectiveSchedule', 'effective_schedule');
const cadenceEffectiveMode = cadence => field(cadence, 'effectiveMode', 'EffectiveMode', 'effective_mode');
const cadenceSystemDefault = cadence => field(cadence, 'systemDefault', 'SystemDefault', 'system_default');
const cadenceOptedOut = cadence => Boolean(field(cadence, 'optedOut', 'OptedOut', 'opted_out'));
const cadenceOverrideHonored = cadence => Boolean(field(cadence, 'overrideHonored', 'OverrideHonored', 'override_honored'));

// A human-readable description of a 5-field cron expression (minute, hour,
// day-of-month, month, day-of-week — the robfig/cron "standard" grammar the
// API validates with). Returns '' for an empty/invalid expression. This is a
// best-effort overview, not a full cron parser: it covers the common shapes
// (specific times, daily/weekly/monthly, ranges, lists, and steps) and falls
// back to a generic note for anything more exotic.
const CRON_DAY_NAMES = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
const CRON_MONTH_NAMES = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];

function describeCronField(value, names, singularUnit) {
  // A single value, a list (a,b), a range (a-b), or a step (*/n, a-b/n).
  if (value === '*') return `every ${singularUnit}`;
  const stepMatch = value.match(/^(.+)\/(\d+)$/);
  if (stepMatch) {
    const base = stepMatch[1];
    const step = stepMatch[2];
    if (base === '*') return `every ${step} ${singularUnit}s`;
    const [start, end] = base.split('-');
    const range = end ? ` from ${names ? names[Number(start)] : start} to ${names ? names[Number(end)] : end}` : ` from ${names ? names[Number(start)] : start}`;
    return `every ${step} ${singularUnit}s${range}`;
  }
  if (value.includes('-')) {
    const [start, end] = value.split('-');
    return `from ${names ? names[Number(start)] : start} to ${names ? names[Number(end)] : end}`;
  }
  if (value.includes(',')) {
    const parts = value.split(',').map(part => (names ? names[Number(part)] : part));
    return parts.join(', ');
  }
  return names ? names[Number(value)] : value;
}

function pad2(number) {
  return String(number).padStart(2, '0');
}

function describeCron(expression) {
  if (!expression || typeof expression !== 'string') return '';
  const parts = expression.trim().split(/\s+/);
  if (parts.length !== 5) return '';
  const [minute, hour, dayOfMonth, month, dayOfWeek] = parts;
  const isWildcard = field => field === '*';
  // A "specific time" is a fixed minute AND hour (no steps/wildcards), e.g.
  // "0 3" (03:00) or "30 8" (08:30).
  const isSpecificTime = !isWildcard(minute) && !isWildcard(hour) && !minute.includes('/') && !hour.includes('/');

  const timePhrase = () => {
    const m = Number(minute);
    const h = Number(hour);
    if (Number.isNaN(m) || Number.isNaN(h)) return `${minute}:${hour}`;
    return `${pad2(h % 24)}:${pad2(m)}`;
  };

  // The "when" clause: the day/month/day-of-week constraints, phrased to read
  // naturally after "Every" (e.g. "Monday to Friday", "day 1", "in February").
  // A day-of-week range reads as "Monday to Friday" (not "from Monday to
  // Friday") so it fits after "Every".
  const whenPieces = [];
  if (!isWildcard(dayOfMonth)) whenPieces.push(`day ${describeCronField(dayOfMonth, null, 'day')}`);
  if (!isWildcard(month)) whenPieces.push(`in ${describeCronField(month, CRON_MONTH_NAMES, 'month')}`);
  if (!isWildcard(dayOfWeek)) {
    const dow = describeCronField(dayOfWeek, CRON_DAY_NAMES, 'day');
    whenPieces.push(dow.startsWith('from ') ? dow.slice('from '.length) : dow);
  }
  const when = whenPieces.join(', ');

  if (isSpecificTime) {
    return when ? `Every ${when} at ${timePhrase()}.` : `Every day at ${timePhrase()}.`;
  }
  // A non-specific time (a */n minute, a */n hour, or a wildcard): describe
  // the cadence directly, then append any day/month constraints.
  const minutePhrase = describeCronField(minute, null, 'minute');
  const hourPhrase = describeCronField(hour, null, 'hour');
  let cadencePhrase;
  if (minutePhrase.startsWith('every')) {
    cadencePhrase = minutePhrase; // e.g. "every 15 minutes"
  } else if (hourPhrase.startsWith('every')) {
    cadencePhrase = `at minute ${minute} of ${hourPhrase}`; // e.g. "at minute 0 of every 2 hours"
  } else {
    cadencePhrase = `at ${timePhrase()}`; // a fixed minute with a wildcard/step hour
  }
  const capitalized = cadencePhrase.charAt(0).toUpperCase() + cadencePhrase.slice(1);
  return when ? `${capitalized}, ${when}.` : `${capitalized}.`;
}

// Common refresh intervals offered in the editor (a Go duration string). The
// "0" interval opts the source OUT of periodic polling (honored when the admin
// gate allows it); it is still refreshable on run kickoff or manually.
const INTERVAL_CHOICES = [
  {value: '', label: 'System default'},
  {value: '0', label: 'No scheduled refresh'},
  {value: '30s', label: '30 seconds'},
  {value: '1m', label: '1 minute'},
  {value: '2m', label: '2 minutes'},
  {value: '5m', label: '5 minutes'},
  {value: '10m', label: '10 minutes'},
  {value: '30m', label: '30 minutes'},
  {value: '1h', label: '1 hour'},
  {value: '6h', label: '6 hours'},
  {value: '12h', label: '12 hours'},
  {value: '24h', label: '24 hours'},
];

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
    apiFetch('/api/source-credentials', {signal: controller.signal})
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
      const response = await apiFetch(`/api/pipelines/${pipelineId}/source`, {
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
        <SelectPicker
          id={`source-kind-${pipelineId}`}
          value={kind}
          onChange={event => setKind(event.target.value)}
          options={KINDS.map(option => ({value: option.value, label: option.label}))}
        />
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
        <SelectPicker
          id={`source-credential-${pipelineId}`}
          value={credential}
          onChange={event => setCredential(event.target.value)}
          options={[
            {value: '', label: 'None (public source)'},
            ...credentials.map(cred => ({
              value: cred.name ?? cred.Name,
              label: `${cred.name ?? cred.Name}${cred.kind ?? cred.Kind ? ` (${cred.kind ?? cred.Kind})` : ''}`,
            })),
          ]}
        />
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
// reference, credential, last sync state, refresh cadence) with Sync / Edit /
// Detach actions, or the attach form when none is attached. The panel fetches
// the FULL source view itself (GET /api/pipelines/{id}/source) because the
// list endpoint (GET /api/pipeline-sources) omits the cadence block; `source`
// is only the initial hint of whether a source exists. `onChange` re-fetches
// the list (for the parent's bookkeeping).
function PipelineSource({pipelineId, source, systemInfo, can, onChange}) {
  // Editing (attach/edit/detach/cadence) needs pipelines.can-edit; Sync
  // needs pipelines.can-edit too (refresh door). Read-only viewers see
  // the attached source's facts only.
  const canEdit = typeof can !== 'function' || can('pipelines.can-edit', pipelineId);
  const [editing, setEditing] = useState(false);
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');
  // The full source view (with the cadence block), fetched on mount and after
  // any change. Null while loading; the panel renders from it once loaded.
  const [view, setView] = useState(undefined);
  // The refresh cadence editor (F-21.5.1): the pipeline's declared periodic
  // refresh policy (an interval OR a cron schedule), edited inline on the
  // source panel. `cadenceMode` is 'interval' | 'cron'; a cron schedule drives
  // the refresh when set (the interval is then ignored by the API).
  const [editingCadence, setEditingCadence] = useState(false);
  const [cadenceMode, setCadenceMode] = useState('interval');
  const [cadenceInterval, setCadenceInterval] = useState('');
  const [cadenceSchedule, setCadenceSchedule] = useState('');
  const [cadenceError, setCadenceError] = useState('');

  const loadView = () => {
    const controller = new AbortController();
    apiFetch(`/api/pipelines/${pipelineId}/source`, {signal: controller.signal})
      .then(response => {
        if (response.status === 404) return null; // no source attached
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      })
      .then(data => setView(data || null))
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
      });
    return () => controller.abort();
  };

  // Fetch the full view on mount and whenever the parent signals a change
  // (the list re-fetch bumps `source`, which we use as the reload trigger).
  useEffect(loadView, [pipelineId, source]);

  const cadence = view ? sourceCadence(view) : null;
  const declaredInterval = cadence ? cadenceDeclaredInterval(cadence) || '' : '';
  const declaredSchedule = cadence ? cadenceDeclaredSchedule(cadence) || '' : '';
  const effectiveSchedule = cadence ? cadenceEffectiveSchedule(cadence) || '' : '';
  // The admin gate (F-21.5.1) has TWO halves: the global config knob (from
  // GET /api/system/info) and the per-pipeline flag (from the cadence view's
  // override_honored, which is the AND of both). The cadence editor is shown
  // only when the override is actually honored; when either half is closed the
  // effective cadence is the system default regardless of any declared policy,
  // so there is nothing to edit. Before the cadence view loads, fall back to
  // the global knob (treated as allowed when system info is still loading) so
  // the editor is not briefly hidden on load.
  const pipelineSourceInfo = systemInfo ? field(systemInfo, 'pipelineSource', 'pipeline_source') : null;
  const globalOverridesAllowed = pipelineSourceInfo ? field(pipelineSourceInfo, 'overridesAllowed', 'overrides_allowed') !== false : true;
  const overridesAllowed = cadence ? cadenceOverrideHonored(cadence) : globalOverridesAllowed;

  function startCadenceEdit() {
    // A declared cron schedule drives the refresh (the interval is ignored),
    // so open in cron mode when one is set; otherwise interval mode.
    setCadenceMode(declaredSchedule ? 'cron' : 'interval');
    setCadenceInterval(declaredInterval);
    setCadenceSchedule(declaredSchedule);
    setCadenceError('');
    setEditingCadence(true);
  }

  async function saveCadence() {
    setBusy('cadence');
    setCadenceError('');
    // Validate the cron client-side (the API also validates it) so a malformed
    // expression is caught before the round trip.
    if (cadenceMode === 'cron' && cadenceSchedule.trim()) {
      const parts = cadenceSchedule.trim().split(/\s+/);
      if (parts.length !== 5) {
        setCadenceError('A cron schedule needs five fields: minute, hour, day-of-month, month, day-of-week.');
        setBusy('');
        return;
      }
    }
    try {
      // A partial pipeline update: only the periodicRefresh policy is carried,
      // so the pipeline's jobs / triggers / etc. are left untouched. The mode
      // decides which control is sent; an empty value reverts to the system
      // default cadence.
      const policy = cadenceMode === 'cron'
        ? {schedule: cadenceSchedule.trim()}
        : {interval: cadenceInterval};
      const response = await apiFetch(`/api/pipelines/${pipelineId}`, {
        method: 'PUT',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({periodicRefresh: policy}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setEditingCadence(false);
      onChange();
    } catch (reason) {
      setCadenceError(reason.message);
    } finally {
      setBusy('');
    }
  }

  async function detach() {
    setBusy('detach');
    setError('');
    try {
      const response = await apiFetch(`/api/pipelines/${pipelineId}/source`, {method: 'DELETE'});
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
      const response = await apiFetch(`/api/pipelines/${pipelineId}/source/refresh`, {method: 'POST'});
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
        existing={view || source}
        onSaved={() => {
          setEditing(false);
          onChange();
        }}
        onCancel={() => setEditing(false)}
      />
    );
  }

  // While the full view loads, fall back to the list hint (or show nothing if
  // the parent has no source for this pipeline).
  const current = view !== undefined ? view : source;
  if (!current) {
    return (
      <div className="source-panel source-panel-empty">
        <span className="source-empty-text">
          <GitPullRequestIcon size={14} /> No source attached — this pipeline's definition is authored in the UI.
        </span>
        {canEdit && <Button size="small" onClick={() => setEditing(true)}>Attach source</Button>}
      </div>
    );
  }

  const state = sourceState(current) || {};
  const lastError = stateLastError(state);
  const failed = Boolean(lastError);
  const effectiveInterval = cadence ? cadenceEffectiveInterval(cadence) : '';
  const systemDefault = cadence ? cadenceSystemDefault(cadence) : '';

  return (
    <div className="source-panel">
      {error && <Banner variant="critical" title={error} onDismiss={() => setError("")}/>}
      <div className="source-panel-main">
        <div className="source-meta">
          <span className={`kind-chip kind-${sourceKind(current)}`}>{sourceKind(current)}</span>
          <span className="source-reference" title={sourceReference(current)}>
            {stripTypePrefix(sourceReference(current), sourceKind(current))}
          </span>
          {sourceCredential(current) && <span className="source-credential">credential: {sourceCredential(current)}</span>}
          <span className={failed ? 'source-error' : 'source-synced'}>
            {failed ? `Sync error: ${lastError}` : `Last synced ${formatTime(stateLastSyncedAt(state))}`}
          </span>
        </div>
        {overridesAllowed && canEdit && (
        <div className="source-cadence">
          {editingCadence ? (
            <div className="source-cadence-editor">
              {cadenceError && <Banner variant="critical" title={cadenceError} onDismiss={() => setCadenceError('')}/>}
              <div className="source-cadence-mode">
                <label className="source-cadence-mode-option">
                  <input
                    type="radio"
                    name={`cadence-mode-${pipelineId}`}
                    checked={cadenceMode === 'interval'}
                    onChange={() => setCadenceMode('interval')}
                  />
                  Interval
                </label>
                <label className="source-cadence-mode-option">
                  <input
                    type="radio"
                    name={`cadence-mode-${pipelineId}`}
                    checked={cadenceMode === 'cron'}
                    onChange={() => setCadenceMode('cron')}
                  />
                  Cron schedule
                </label>
              </div>
              {cadenceMode === 'interval' ? (
                <div className="source-cadence-row">
                  <label className="source-cadence-label" htmlFor={`cadence-${pipelineId}`}>Refresh interval</label>
                  <SelectPicker
                    id={`cadence-${pipelineId}`}
                    size="small"
                    value={cadenceInterval}
                    onChange={event => setCadenceInterval(event.target.value)}
                    options={INTERVAL_CHOICES.map(choice => ({value: choice.value, label: choice.label}))}
                  />
                </div>
              ) : (
                <div className="source-cadence-row">
                  <label className="source-cadence-label" htmlFor={`cadence-cron-${pipelineId}`}>Cron schedule</label>
                  <TextInput
                    id={`cadence-cron-${pipelineId}`}
                    size="small"
                    value={cadenceSchedule}
                    onChange={event => setCadenceSchedule(event.target.value)}
                    placeholder="e.g. 0 3 * * *"
                    className="source-cadence-cron-input"
                  />
                  <span className="field-hint">Five fields: minute, hour, day-of-month, month, day-of-week.</span>
                  {cadenceSchedule.trim() && (
                    <span className="source-cadence-description">
                      {describeCron(cadenceSchedule.trim()) || 'Enter a valid 5-field cron expression.'}
                    </span>
                  )}
                </div>
              )}
              <div className="source-cadence-actions">
                <Button size="small" variant="primary" disabled={busy === 'cadence'} onClick={saveCadence}>
                  {busy === 'cadence' ? 'Saving…' : 'Save'}
                </Button>
                <Button size="small" onClick={() => setEditingCadence(false)} disabled={busy === 'cadence'}>Cancel</Button>
              </div>
            </div>
          ) : (
            <>
              <span className="source-cadence-text">
                {cadenceOptedOut(cadence)
                  ? 'No scheduled refresh — sync manually or on run kickoff.'
                  : effectiveSchedule
                    ? `Refreshes on a cron schedule: ${effectiveSchedule}`
                    : `Refreshes every ${effectiveInterval || systemDefault || 'system default'}${declaredInterval && declaredInterval !== effectiveInterval ? ` (system default ${systemDefault})` : ''}`}
                {effectiveSchedule && <span className="source-cadence-description"> {describeCron(effectiveSchedule)}</span>}
              </span>
              <Button size="small" variant="invisible" onClick={startCadenceEdit}>Change</Button>
            </>
          )}
        </div>
        )}
      </div>
      {canEdit && (
      <div className="source-actions">
        <Button size="small" leadingVisual={SyncIcon} disabled={busy === 'sync'} onClick={sync}>
          {busy === 'sync' ? 'Syncing…' : 'Sync now'}
        </Button>
        <Button size="small" onClick={() => setEditing(true)}>Edit</Button>
        <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={busy === 'detach'} onClick={detach}>
          {busy === 'detach' ? 'Detaching…' : 'Detach'}
        </Button>
      </div>
      )}
    </div>
  );
}

export {PipelineSource, formatTime};