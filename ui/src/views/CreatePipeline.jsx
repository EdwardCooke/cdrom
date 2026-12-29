import React, {useState} from 'react';
import {Banner, Button, TextInput, Textarea} from '@primer/react';
import {apiFetch} from '../lib/session';

// The JSON body POST /api/pipelines accepts (internal/api pipelineRequest):
// name and description. Jobs are NOT added here — a pipeline is created empty
// and its jobs are defined afterwards (e.g. via the file-format import).
function CreatePipeline({onCreated, onCancel}) {
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  async function submit(event) {
    event.preventDefault();
    setError('');
    const trimmedName = name.trim();
    if (!trimmedName) {
      setError('A pipeline name is required.');
      return;
    }
    setSubmitting(true);
    try {
      const response = await apiFetch('/api/pipelines', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({name: trimmedName, description: description.trim() || undefined}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      onCreated(await response.json());
    } catch (reason) {
      setError(reason.message);
      setSubmitting(false);
    }
  }

  return (
    <form className="create-form" onSubmit={submit}>
      <div className="page-heading">
        <div>
          <div className="eyebrow">WORKSPACE / PIPELINES / NEW</div>
          <h1>New pipeline</h1>
          <p className="subtitle">Create an empty pipeline; its jobs are defined afterwards.</p>
        </div>
        <Button onClick={onCancel} disabled={submitting}>Cancel</Button>
      </div>

      {error && <Banner variant="critical" title={error} onDismiss={() => setError("")}/>}

      <div className="field">
        <label htmlFor="pipeline-name">Name</label>
        <TextInput
          id="pipeline-name"
          value={name}
          onChange={event => setName(event.target.value)}
          placeholder="e.g. build-and-deploy"
          required
        />
      </div>
      <div className="field">
        <label htmlFor="pipeline-description">Description <span className="optional">(optional)</span></label>
        <Textarea
          id="pipeline-description"
          value={description}
          onChange={event => setDescription(event.target.value)}
          rows={2}
        />
      </div>

      <div className="form-actions">
        <Button type="submit" variant="primary" disabled={submitting}>
          {submitting ? 'Creating…' : 'Create pipeline'}
        </Button>
      </div>
    </form>
  );
}

export default CreatePipeline;