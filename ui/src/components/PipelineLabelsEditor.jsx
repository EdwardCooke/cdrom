import React, {useEffect, useState} from 'react';
import {Button, TextInput} from '@primer/react';
import {pipelineId, pipelineLabels, sortedLabelEntries} from '../lib/pipeline';
import {apiFetch} from '../lib/session';

export default function PipelineLabelsEditor({pipeline, onChange, can}) {
  // Read-only when the caller cannot edit the pipeline (PATCH door).
  const readOnly = typeof can === 'function' && !can('pipelines.can-edit', pipelineId(pipeline));
  const [rows, setRows] = useState(() => sortedLabelEntries(pipelineLabels(pipeline)).map(([key, value]) => ({key, value})));
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const [saved, setSaved] = useState(false);

  // Re-seed when the pipeline object is replaced (after a save, the parent
  // re-fetches the list and passes the fresh pipeline down). The `saved`
  // confirmation is NOT cleared here — it is cleared only by an edit, so the
  // user actually sees it after a save.
  useEffect(() => {
    setRows(sortedLabelEntries(pipelineLabels(pipeline)).map(([key, value]) => ({key, value})));
  }, [pipeline]);

  function updateRow(index, patch) {
    setRows(current => current.map((row, i) => (i === index ? {...row, ...patch} : row)));
    setSaved(false);
  }

  async function saveLabels() {
    const labels = {};
    for (const row of rows) {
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
    setSaving(true);
    setError('');
    try {
      const response = await apiFetch(`/api/pipelines/${encodeURIComponent(pipelineId(pipeline))}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({labels}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setSaved(true);
      onChange();
    } catch (reason) {
      setError(reason.message);
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className="labels-editor">
      <p className="labels-editor-hint">
        Key/value metadata attached to this pipeline. Labels are combined with the labels of a run's
        other resources (job, environment, agent group, agent) onto the run — they never gate or route work.
      </p>
      {rows.map((row, index) => (
        <div className="labels-row" key={index}>
          <TextInput
            value={row.key}
            placeholder="key"
            aria-label={`Label ${index + 1} key`}
            disabled={saving || readOnly}
            onChange={event => updateRow(index, {key: event.target.value})}
          />
          <span className="labels-row-separator" aria-hidden="true">=</span>
          <TextInput
            value={row.value}
            placeholder="value"
            aria-label={`Label ${index + 1} value`}
            disabled={saving || readOnly}
            onChange={event => updateRow(index, {value: event.target.value})}
          />
          <Button
            size="small"
            variant="danger"
            disabled={saving || readOnly}
            aria-label={`Remove label ${row.key || index + 1}`}
            onClick={() => {
              setRows(current => current.filter((_, i) => i !== index));
              setSaved(false);
            }}
          >
            Remove
          </Button>
        </div>
      ))}
      <div className="labels-editor-actions">
        <Button size="small" disabled={saving || readOnly} onClick={() => {
          setRows(current => [...current, {key: '', value: ''}]);
          setSaved(false);
        }}>
          Add label
        </Button>
        <Button size="small" variant="primary" disabled={saving || readOnly} onClick={saveLabels}>
          {saving ? 'Saving…' : 'Save labels'}
        </Button>
        {saved && <span className="labels-editor-saved">Saved</span>}
        {error && <span className="run-rename-error">{error}</span>}
      </div>
      {rows.length === 0 && <p className="labels-editor-empty">No labels yet — add one, or save to clear the set.</p>}
    </div>
  );
}

// The run status enum (mirrors the API's RunStatus). The API marshals the
// proto enum as its NUMBER (encoding/json on a protobuf message), so the
// status arrives as an integer; map it to a label. The names are kept for
// reference (RUN_STATUS_PENDING = 1, etc.). 6 is WAITING_GATE: every
// in-flight job is paused at a gate (approval / manual proceed / parked) —
// the run waits on a DECISION, not on compute. The label stays SHORT (fits
// the status column on one line); the chip's title spells the state out.
