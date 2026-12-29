import React, {useState} from 'react';
import {ToggleSwitch} from '@primer/react';
import {pipelineId, pipelineDisabled} from '../lib/pipeline';
import {apiFetch} from '../lib/session';

export default function PipelineEnabledToggle({pipeline, onChange, can}) {
  // Read-only when the caller cannot edit the pipeline (PATCH door).
  const readOnly = typeof can === 'function' && !can('pipelines.can-edit', pipelineId(pipeline));
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const disabled = pipelineDisabled(pipeline);

  async function setDisabled(next) {
    setSaving(true);
    setError('');
    try {
      const response = await apiFetch(`/api/pipelines/${encodeURIComponent(pipelineId(pipeline))}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({disabled: next}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      onChange();
    } catch (reason) {
      setError(reason.message);
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className="danger-zone-card">
      <div className="danger-zone-card-body">
        <h3 className="danger-zone-card-title">{disabled ? 'Pipeline is disabled' : 'Disable pipeline'}</h3>
        <p className="danger-zone-card-text">
          {disabled
            ? 'No new runs start until this pipeline is re-enabled. Runs already in flight finish normally.'
            : 'Disabling stops manual, scheduled, webhook, event, resumption, and rerun starts. Runs already in flight finish normally.'}
        </p>
        {error && <span className="run-rename-error">{error}</span>}
      </div>
      <div className="danger-zone-card-action">
        <ToggleSwitch
          id="pipeline-enabled"
          checked={!disabled}
          onChange={setChecked => setDisabled(!setChecked)}
          size="small"
          disabled={saving || readOnly}
          aria-label="Pipeline enabled"
          buttonLabelOn="Enabled"
          buttonLabelOff="Disabled"
        />
      </div>
    </div>
  );
}

// The pipeline's LABELS editor (F-29), on the Settings tab: a key/value row
// list saved through the lightweight PATCH door ({"labels": {...}} — an
// empty set clears them), so editing labels does not churn the pipeline's
// version history. The draft is seeded from the pipeline's current labels
// whenever the pipeline object changes (a save re-fetches, which re-seeds
// the editor with the stored set). Rows are keyed by their position, so a
// duplicate key is caught at save time rather than silently overwriting.
