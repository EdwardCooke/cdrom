import React, {useState} from 'react';
import {Button, Dialog, TextInput} from '@primer/react';
import {TrashIcon} from '@primer/octicons-react';
import {apiFetch} from '../lib/session';

// The credential's DELETE card, in the edit screen's Danger zone: a
// confirmation dialog requiring the credential's NAME to be typed (the name
// is shown in the dialog text so it can be copied and pasted). Deleting is
// permanent: the credential disappears from the list, and sources that name
// it can no longer authenticate (the API refuses the delete while a source
// still names it — detach those first). Recreating the same name later
// makes a fresh credential, not a revival.
export default function SourceCredentialDeleteCard({name, onDeleted}) {
  const [dialogOpen, setDialogOpen] = useState(false);
  const [nameDraft, setNameDraft] = useState('');
  const [deleting, setDeleting] = useState(false);
  const [error, setError] = useState('');

  async function confirmDelete() {
    if (nameDraft.trim() !== name) {
      setError(`Type the credential name exactly: “${name}”.`);
      return;
    }
    setDeleting(true);
    setError('');
    try {
      const response = await apiFetch(`/api/source-credentials/${encodeURIComponent(name)}`, {method: 'DELETE'});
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
          <h3 className="danger-zone-card-title">Delete credential</h3>
          <p className="danger-zone-card-text">
            Delete “{name}”. It disappears from the list and sources that name it can no longer authenticate. Detach those sources first.
          </p>
        </div>
        <div className="danger-zone-card-action">
          <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={deleting} onClick={() => {setNameDraft(''); setError(''); setDialogOpen(true);}}>
            Delete credential
          </Button>
        </div>
      </div>
      {dialogOpen && (
        <Dialog
          title="Delete credential"
          subtitle={`This deletes “${name}”. It disappears from the list and sources that name it can no longer authenticate. Detach those sources first.`}
          width="medium"
          onClose={() => setDialogOpen(false)}
          footerButtons={[
            {
              content: 'Cancel',
              buttonType: 'default',
              onClick: () => setDialogOpen(false),
            },
            {
              content: deleting ? 'Deleting…' : 'Delete credential',
              buttonType: 'danger',
              disabled: deleting || nameDraft.trim() !== name,
              onClick: confirmDelete,
            },
          ]}
        >
          <Dialog.Body>
            <div className="field">
              <label htmlFor="delete-credential-name">Type the credential name to confirm</label>
              <TextInput
                id="delete-credential-name"
                autoFocus
                value={nameDraft}
                placeholder={name}
                disabled={deleting}
                aria-label="Type the credential name to confirm"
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
