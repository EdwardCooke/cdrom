import React, {useState} from 'react';
import {Banner, Button, Select, TextInput, Textarea} from '@primer/react';
import {PlusIcon} from '@primer/octicons-react';

// The JSON body POST /api/pipelines accepts (internal/api pipelineRequest):
// name, description, and jobs — each job a key plus a spec with steps. A step
// is a shell command by default; params carry the handler's settings.
const emptyJob = () => ({key: '', name: '', command: ''});

function CreatePipeline({onCreated, onCancel}) {
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [jobs, setJobs] = useState([emptyJob()]);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  const updateJob = (index, patch) =>
    setJobs(current => current.map((job, i) => (i === index ? {...job, ...patch} : job)));

  async function submit(event) {
    event.preventDefault();
    setError('');
    const trimmedName = name.trim();
    if (!trimmedName) {
      setError('A pipeline name is required.');
      return;
    }
    const jobList = jobs
      .filter(job => job.key.trim() || job.command.trim())
      .map(job => ({
        key: job.key.trim(),
        name: job.name.trim() || undefined,
        spec: job.command.trim()
          ? {steps: [{name: job.key.trim() || 'run', type: 'shell', params: {command: {string: job.command.trim()}}}]}
          : undefined,
      }));
    if (jobList.some(job => !job.key)) {
      setError('Every job needs a key.');
      return;
    }
    const keys = jobList.map(job => job.key);
    if (new Set(keys).size !== keys.length) {
      setError('Job keys must be unique.');
      return;
    }
    setSubmitting(true);
    try {
      const response = await fetch('/api/pipelines', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({name: trimmedName, description: description.trim() || undefined, jobs: jobList}),
      });
      if (!response.ok) {
        const detail = await response.text();
        throw new Error(detail || `Request failed (${response.status})`);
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
          <p className="subtitle">Define a pipeline and its jobs.</p>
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

      <div className="section-heading jobs-heading"><h2>Jobs</h2></div>
      {jobs.map((job, index) => (
        <div className="job-card" key={index}>
          <div className="field-row">
            <div className="field">
              <label htmlFor={`job-key-${index}`}>Key</label>
              <TextInput
                id={`job-key-${index}`}
                value={job.key}
                onChange={event => updateJob(index, {key: event.target.value})}
                placeholder="e.g. build"
              />
            </div>
            <div className="field">
              <label htmlFor={`job-name-${index}`}>Name <span className="optional">(optional)</span></label>
              <TextInput
                id={`job-name-${index}`}
                value={job.name}
                onChange={event => updateJob(index, {name: event.target.value})}
                placeholder="e.g. Build the app"
              />
            </div>
          </div>
          <div className="field">
            <label htmlFor={`job-command-${index}`}>Shell command</label>
            <TextInput
              id={`job-command-${index}`}
              value={job.command}
              onChange={event => updateJob(index, {command: event.target.value})}
              placeholder="e.g. make build"
            />
          </div>
          {jobs.length > 1 && (
            <Button variant="danger" size="small" onClick={() => setJobs(current => current.filter((_, i) => i !== index))}>
              Remove job
            </Button>
          )}
        </div>
      ))}
      <Button leadingVisual={PlusIcon} variant="invisible" onClick={() => setJobs(current => [...current, emptyJob()])}>
        Add job
      </Button>

      <div className="form-actions">
        <Button type="submit" variant="primary" disabled={submitting}>
          {submitting ? 'Creating…' : 'Create pipeline'}
        </Button>
      </div>
    </form>
  );
}

export default CreatePipeline;