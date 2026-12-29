import React, {useState} from 'react';
import {Button, Dialog, TextInput} from '@primer/react';
import {PencilIcon} from '@primer/octicons-react';
import {pipelineId, pipelineName} from '../lib/pipeline';
import {apiFetch} from '../lib/session';

// The pipeline's RENAME card, in the Settings tab's Danger zone: a dialog
// asking for a new name, with the consequence spelled out — the name is the
// pipeline's identity for name-based references (event triggers watch
// pipelines by name), so renaming severs those links until they are updated.
// Saved through the lightweight PATCH door ({"name": ...}), so a rename does
// not churn the pipeline's version history. Display casing is preserved
// exactly as typed; identity is case-insensitive.
export default function PipelineRenameCard({pipeline, onChanged, can}) {
  // Hidden when the caller cannot edit the pipeline (PATCH door).
  if (typeof can === 'function' && !can('pipelines.can-edit', pipelineId(pipeline))) return null;
  const [dialogOpen, setDialogOpen] = useState(false);
  const [nameDraft, setNameDraft] = useState('');
  const [renaming, setRenaming] = useState(false);
  const [error, setError] = useState('');
  const name = pipelineName(pipeline);

  async function confirmRename() {
    const trimmed = nameDraft.trim();
    if (!trimmed) {
      setError('A name is required.');
      return;
    }
    if (trimmed === name) {
      setDialogOpen(false);
      return;
    }
    setRenaming(true);
    setError('');
    try {
      const response = await apiFetch(`/api/pipelines/${encodeURIComponent(pipelineId(pipeline))}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({name: trimmed}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setDialogOpen(false);
      onChanged();
    } catch (reason) {
      setError(reason.message);
    } finally {
      setRenaming(false);
    }
  }

  return (
    <>
      <div className="danger-zone-card">
        <div className="danger-zone-card-body">
          <h3 className="danger-zone-card-title">Rename pipeline</h3>
          <p className="danger-zone-card-text">
            Rename “{name}”. References by name — event triggers using this pipeline — will need the new name. Runs, history, and definitions are untouched.
          </p>
        </div>
        <div className="danger-zone-card-action">
          <Button size="small" leadingVisual={PencilIcon} disabled={renaming} onClick={() => {setNameDraft(name); setError(''); setDialogOpen(true);}}>
            Rename pipeline
          </Button>
        </div>
      </div>
      {dialogOpen && (
        <Dialog
          title="Rename pipeline"
          subtitle={`Rename “${name}”? The new name is used for display and for name-based references. Event triggers that watch this pipeline by its old name will stop firing until they are updated to the new name. Runs, history, and definitions are untouched.`}
          width="medium"
          onClose={() => setDialogOpen(false)}
          footerButtons={[
            {
              content: 'Cancel',
              buttonType: 'default',
              onClick: () => setDialogOpen(false),
            },
            {
              content: renaming ? 'Renaming…' : 'Rename pipeline',
              buttonType: 'primary',
              disabled: renaming || !nameDraft.trim() || nameDraft.trim() === name,
              onClick: confirmRename,
            },
          ]}
        >
          <Dialog.Body>
            <div className="field">
              <label htmlFor="rename-pipeline-name">New pipeline name</label>
              <TextInput
                id="rename-pipeline-name"
                autoFocus
                value={nameDraft}
                placeholder="New pipeline name"
                disabled={renaming}
                aria-label="New pipeline name"
                onChange={event => setNameDraft(event.target.value)}
                onKeyDown={event => {
                  if (event.key === 'Enter' && nameDraft.trim() && nameDraft.trim() !== name) {
                    event.preventDefault();
                    confirmRename();
                  }
                }}
              />
              {error && <span className="run-rename-error">{error}</span>}
            </div>
          </Dialog.Body>
        </Dialog>
      )}
    </>
  );
}
