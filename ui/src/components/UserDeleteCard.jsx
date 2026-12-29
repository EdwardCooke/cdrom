import React, {useState} from 'react';
import {Button, Dialog, TextInput} from '@primer/react';
import {TrashIcon} from '@primer/octicons-react';
import {apiFetch} from '../lib/session';

// The user's DELETE card, in the edit screen's Danger zone: a confirmation
// dialog requiring the user's USERNAME to be typed (the username is shown in
// the dialog text so it can be copied and pasted). Removing is a deprovision:
// the user disappears from the list and can no longer sign in, but the row
// (history, actor references) is retained — creating the same username again
// makes a brand-new user, not a revival.
export default function UserDeleteCard({id, username, onDeleted}) {
  const [dialogOpen, setDialogOpen] = useState(false);
  const [nameDraft, setNameDraft] = useState('');
  const [deleting, setDeleting] = useState(false);
  const [error, setError] = useState('');

  async function confirmDelete() {
    if (nameDraft.trim() !== username) {
      setError(`Type the username exactly: “${username}”.`);
      return;
    }
    setDeleting(true);
    setError('');
    try {
      const response = await apiFetch(`/api/users/${encodeURIComponent(id)}`, {method: 'DELETE'});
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
          <h3 className="danger-zone-card-title">Remove user</h3>
          <p className="danger-zone-card-text">
            Remove “{username}”. They disappear from the list and can no longer sign in. Their history is kept, and creating the same username again makes a brand-new user.
          </p>
        </div>
        <div className="danger-zone-card-action">
          <Button size="small" variant="danger" leadingVisual={TrashIcon} disabled={deleting} onClick={() => {setNameDraft(''); setError(''); setDialogOpen(true);}}>
            Remove user
          </Button>
        </div>
      </div>
      {dialogOpen && (
        <Dialog
          title="Remove user"
          subtitle={`This removes “${username}”. They disappear from the list and can no longer sign in. Their history is kept, and creating the same username again makes a brand-new user.`}
          width="medium"
          onClose={() => setDialogOpen(false)}
          footerButtons={[
            {
              content: 'Cancel',
              buttonType: 'default',
              onClick: () => setDialogOpen(false),
            },
            {
              content: deleting ? 'Removing…' : 'Remove user',
              buttonType: 'danger',
              disabled: deleting || nameDraft.trim() !== username,
              onClick: confirmDelete,
            },
          ]}
        >
          <Dialog.Body>
            <div className="field">
              <label htmlFor="delete-user-username">Type the username to confirm</label>
              <TextInput
                id="delete-user-username"
                autoFocus
                value={nameDraft}
                placeholder={username}
                disabled={deleting}
                aria-label="Type the username to confirm"
                onChange={event => setNameDraft(event.target.value)}
                onKeyDown={event => {
                  if (event.key === 'Enter' && nameDraft.trim() === username) {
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
