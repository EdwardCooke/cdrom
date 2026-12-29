import React, {useState} from 'react';
import {Button, Dialog, TextInput} from '@primer/react';
import {TrashIcon} from '@primer/octicons-react';
import {pipelineId, pipelineName} from '../lib/pipeline';
import {apiFetch} from '../lib/session';

export default function PipelineDeleteCard({pipeline, onDeleted, can}) {
  // Hidden when the caller cannot delete the pipeline.
  if (typeof can === 'function' && !can('pipelines.can-delete', pipelineId(pipeline))) return null;
  const [dialogOpen, setDialogOpen] = useState(false);
  const [nameDraft, setNameDraft] = useState('');
  const [deleting, setDeleting] = useState(false);
  const [error, setError] = useState('');
  const name = pipelineName(pipeline);

  async function confirmDelete() {
    if (nameDraft.trim() !== name) {
      setError(`Type the pipeline name exactly: “${name}”.`);
      return;
    }
    setDeleting(true);
    setError('');
    try {
      const response = await apiFetch(`/api/pipelines/${encodeURIComponent(pipelineId(pipeline))}`, {method: 'DELETE'});
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setDialogOpen(false);
      onDeleted(await response.json());
    } catch (reason) {
      setError(reason.message);
    } finally {
      setDeleting(false);
    }
  }

  return (
    <>
      <div className="danger-zone-card">
        <div className="danger-zone-card-body">
          <h3 className="danger-zone-card-title">Delete pipeline</h3>
          <p className="danger-zone-card-text">
            Delete “{name}”. It disappears from the list and starts no new runs. Its definitions, runs, and history are kept and can be restored.
          </p>
        </div>
        <div className="danger-zone-card-action">
          <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={deleting} onClick={() => {setNameDraft(''); setError(''); setDialogOpen(true);}}>
            Delete pipeline
          </Button>
        </div>
      </div>
      {dialogOpen && (
        <Dialog
          title="Delete pipeline"
          subtitle={`This deletes “${name}”. It disappears from the list and starts no new runs. Its definitions, runs, and history are kept and can be restored.`}
          width="medium"
          onClose={() => setDialogOpen(false)}
          footerButtons={[
            {
              content: 'Cancel',
              buttonType: 'default',
              onClick: () => setDialogOpen(false),
            },
            {
              content: deleting ? 'Deleting…' : 'Delete pipeline',
              buttonType: 'danger',
              disabled: deleting || nameDraft.trim() !== name,
              onClick: confirmDelete,
            },
          ]}
        >
          <Dialog.Body>
            <div className="field">
              <label htmlFor="delete-pipeline-name">Type the pipeline name to confirm</label>
              <TextInput
                id="delete-pipeline-name"
                autoFocus
                value={nameDraft}
                placeholder={name}
                disabled={deleting}
                aria-label="Type the pipeline name to confirm"
                onChange={event => setNameDraft(event.target.value)}
                onKeyDown={event => {
                  if (event.key === 'Enter' && nameDraft.trim() === name) {
                    event.preventDefault();
                    confirmDelete();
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

// The pipeline's ENABLED toggle, in the Settings tab's Danger zone:
// disabling stops the pipeline from starting NEW runs (manual, trigger,
// resumption, or rerun — enforced in the Database service); runs already in
// flight finish normally. Saved through the lightweight PATCH door
// ({"disabled": ...}), so toggling does not churn the pipeline's version
// history.
