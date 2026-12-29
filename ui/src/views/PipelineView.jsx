import React, {useEffect, useState} from 'react';
import {Banner, Button, TextInput, Textarea, UnderlineNav} from '@primer/react';
import {GearIcon, PencilIcon, PlayIcon} from '@primer/octicons-react';
import {PipelineSource} from '../components/PipelineSource';
import PipelineRuns from './PipelineRuns';
import PipelineLabelsEditor from '../components/PipelineLabelsEditor';
import PipelineEnabledToggle from '../components/PipelineEnabledToggle';
import PipelineRenameCard from '../components/PipelineRenameCard';
import PipelineDeleteCard from '../components/PipelineDeleteCard';
import {pipelineId, pipelineName, pipelineDescription, pipelineDisabled} from '../lib/pipeline';
import {apiFetch} from '../lib/session';

export default function PipelineView({id, tab, pipelines, sourceByPipeline, systemInfo, can, onChange, onBack}) {
  // Permission predicate (from App's /api/me/permissions fetch): hide
  // edit affordances the caller cannot use. Falls back to permissive when
  // the parent did not supply one.
  const canDo = typeof can === 'function' ? can : () => true;
  const pipeline = pipelines.find(candidate => String(pipelineId(candidate)) === String(id));
  const source = sourceByPipeline.get(String(id));
  // The just-deleted state: after a delete, the page stays mounted (the
  // pipeline is gone from the list, so a re-fetch would unmount it) and shows
  // an Undelete button instead. Navigating away drops the state — the
  // pipeline is gone for good until restored through the API.
  const [deleted, setDeleted] = useState(null);
  const [restoring, setRestoring] = useState(false);
  const [restoreError, setRestoreError] = useState('');
  const [activeTab, setActiveTab] = useState(tab === 'settings' ? 'settings' : 'runs');
  // A route change that re-points at ANOTHER pipeline (or re-aliases this
  // one through a legacy path) re-seeds the tab: the seed effect below keys
  // on the route's id + tab.
  useEffect(() => {
    setActiveTab(tab === 'settings' ? 'settings' : 'runs');
  }, [id, tab]);
  // INLINE RENAME of the PIPELINE itself (distinct from the run rename):
  // PATCH /api/pipelines/{id} {"name": ...} — the lightweight door that
  // carries ONLY the new name, so a cosmetic relabel does not churn the
  // pipeline's version history the way a full PUT does.
  const [renamingPipeline, setRenamingPipeline] = useState(false);
  const [pipelineNameDraft, setPipelineNameDraft] = useState('');
  const [savingPipelineName, setSavingPipelineName] = useState(false);
  const [pipelineNameError, setPipelineNameError] = useState('');
  // INLINE DESCRIPTION EDIT, mirroring the rename above: the same PATCH
  // door, carrying ONLY the description (an empty value clears it).
  const [editingDescription, setEditingDescription] = useState(false);
  const [descriptionDraft, setDescriptionDraft] = useState('');
  const [savingDescription, setSavingDescription] = useState(false);
  const [descriptionError, setDescriptionError] = useState('');

  async function submitPipelineRename() {
    const trimmed = pipelineNameDraft.trim();
    if (!trimmed) {
      setPipelineNameError('A name is required.');
      return;
    }
    setSavingPipelineName(true);
    setPipelineNameError('');
    try {
      const response = await apiFetch(`/api/pipelines/${encodeURIComponent(id)}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({name: trimmed}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setRenamingPipeline(false);
      onChange();
    } catch (reason) {
      setPipelineNameError(reason.message);
    } finally {
      setSavingPipelineName(false);
    }
  }

  async function restorePipeline() {
    setRestoring(true);
    setRestoreError('');
    try {
      const response = await apiFetch(`/api/pipelines/${encodeURIComponent(id)}/restore`, {method: 'POST'});
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setDeleted(null);
      onChange();
    } catch (reason) {
      setRestoreError(reason.message);
    } finally {
      setRestoring(false);
    }
  }

  async function submitPipelineDescription() {
    setSavingDescription(true);
    setDescriptionError('');
    try {
      const response = await apiFetch(`/api/pipelines/${encodeURIComponent(id)}`, {
        method: 'PATCH',
        headers: {'Content-Type': 'application/json'},
        // An empty description is a legitimate CLEAR (the API distinguishes
        // "present but empty" from "absent" by key presence).
        body: JSON.stringify({description: descriptionDraft.trim()}),
      });
      if (!response.ok) {
        const detail = await response.json().catch(() => null);
        throw new Error(detail?.error || `Request failed (${response.status})`);
      }
      setEditingDescription(false);
      onChange();
    } catch (reason) {
      setDescriptionError(reason.message);
    } finally {
      setSavingDescription(false);
    }
  }

  // The just-deleted state: the page stays mounted (the pipeline is gone
  // from the list, so a re-fetch would unmount it) and shows an Undelete
  // button instead of the pipeline's content. Navigating away drops the
  // state — the pipeline is gone for good until restored through the API.
  if (deleted) {
    return (
      <div className="deleted-pipeline">
        <div className="page-heading">
          <div>
            <div className="eyebrow">WORKSPACE / PIPELINES / VIEW</div>
            <h1 className="run-title-unnamed">“{deleted.name}” has been deleted</h1>
            <p className="subtitle">The pipeline is hidden and starts no new runs. Its definitions, runs, and history are intact.</p>
          </div>
          <div className="heading-actions">
            <Button onClick={onBack}>Back</Button>
          </div>
        </div>
        <Banner
          variant="warning"
          title="This pipeline has been deleted"
          description="Undelete to bring it back exactly as it was. Leaving this page drops the undelete offer — the pipeline stays deleted until restored through the API."
        />
        <div className="deleted-pipeline-actions">
          <Button variant="primary" disabled={restoring} onClick={restorePipeline}>
            {restoring ? 'Restoring…' : 'Undelete'}
          </Button>
          {restoreError && <span className="run-rename-error">{restoreError}</span>}
        </div>
      </div>
    );
  }

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">WORKSPACE / PIPELINES / VIEW</div>
          {renamingPipeline ? (
            <div className="run-rename-editor">
              <TextInput
                autoFocus
                value={pipelineNameDraft}
                maxLength={255}
                placeholder="Pipeline name"
                disabled={savingPipelineName}
                aria-label="Pipeline name"
                onChange={event => setPipelineNameDraft(event.target.value)}
                onKeyDown={event => {
                  if (event.key === 'Escape' && !savingPipelineName) setRenamingPipeline(false);
                  if (event.key === 'Enter') {
                    event.preventDefault();
                    submitPipelineRename();
                  }
                }}
              />
              <div className="run-rename-actions">
                <Button size="small" variant="primary" disabled={savingPipelineName} onClick={submitPipelineRename}>
                  {savingPipelineName ? 'Saving…' : 'Save'}
                </Button>
                <Button size="small" disabled={savingPipelineName} onClick={() => setRenamingPipeline(false)}>
                  Cancel
                </Button>
              </div>
              {pipelineNameError && <span className="run-rename-error">{pipelineNameError}</span>}
            </div>
          ) : (
            <h1 className="run-title">
              {pipeline ? pipelineName(pipeline) : `Pipeline ${id}`}
              {canDo('pipelines.can-edit', id) && (
                <Button
                  size="small"
                  variant="invisible"
                  leadingVisual={PencilIcon}
                  aria-label="Rename this pipeline"
                  title="Rename this pipeline"
                  className="run-rename-pencil"
                  onClick={() => {
                    setPipelineNameDraft(pipeline ? pipelineName(pipeline) : '');
                    setPipelineNameError('');
                    setRenamingPipeline(true);
                  }}
                />
              )}
            </h1>
          )}
          {/* The pipeline's DESCRIPTION, under the name: the current text (or
              a muted placeholder when unset — never a bare empty line), with
              the same pencil affordance as the name. */}
          {editingDescription ? (
            <div className="run-rename-editor pipeline-description-editor">
              <Textarea
                autoFocus
                value={descriptionDraft}
                rows={2}
                placeholder="What does this pipeline do?"
                disabled={savingDescription}
                aria-label="Pipeline description"
                onChange={event => setDescriptionDraft(event.target.value)}
                onKeyDown={event => {
                  if (event.key === 'Escape' && !savingDescription) setEditingDescription(false);
                }}
              />
              <div className="run-rename-actions">
                <Button size="small" variant="primary" disabled={savingDescription} onClick={submitPipelineDescription}>
                  {savingDescription ? 'Saving…' : 'Save'}
                </Button>
                <Button size="small" disabled={savingDescription} onClick={() => setEditingDescription(false)}>
                  Cancel
                </Button>
              </div>
              {descriptionError && <span className="run-rename-error">{descriptionError}</span>}
            </div>
          ) : (
            <p className="pipeline-description">
              {pipelineDescription(pipeline) || <span className="pipeline-description-placeholder">No description yet</span>}
              {canDo('pipelines.can-edit', id) && (
                <Button
                  size="small"
                  variant="invisible"
                  leadingVisual={PencilIcon}
                  aria-label="Edit this pipeline's description"
                  title="Edit this pipeline's description"
                  className="run-rename-pencil"
                  onClick={() => {
                    setDescriptionDraft(pipeline ? pipelineDescription(pipeline) || '' : '');
                    setDescriptionError('');
                    setEditingDescription(true);
                  }}
                />
              )}
            </p>
          )}
        </div>
        <div className="heading-actions">
          <Button onClick={onBack}>Back</Button>
        </div>
      </div>
      <UnderlineNav aria-label="Pipeline views">
        <UnderlineNav.Item
          as="button"
          aria-current={activeTab === 'runs' ? 'page' : undefined}
          onClick={() => setActiveTab('runs')}
        >
          <PlayIcon size={16} /> Runs
        </UnderlineNav.Item>
        {canDo('pipelines.can-edit', id) && (
          <UnderlineNav.Item
            as="button"
            aria-current={activeTab === 'settings' ? 'page' : undefined}
            onClick={() => setActiveTab('settings')}
          >
            <GearIcon size={16} /> Settings
          </UnderlineNav.Item>
        )}
      </UnderlineNav>
      {activeTab === 'runs' || !canDo('pipelines.can-edit', id) ? (
        <PipelineRuns pipelineId={id} disabled={pipelineDisabled(pipeline)} can={canDo} />
      ) : (
        <div className="pipeline-settings">
          <div className="section-heading settings-section-heading">
            <h2>Labels</h2>
          </div>
          <PipelineLabelsEditor
            pipeline={pipeline}
            onChange={onChange}
            can={canDo}
          />
          <div className="section-heading settings-section-heading">
            <h2>Pipeline source</h2>
          </div>
          <PipelineSource
            pipelineId={id}
            source={source}
            systemInfo={systemInfo}
            can={canDo}
            onChange={onChange}
          />
          {/* The DANGER ZONE, at the bottom like GitHub's settings page:
              the destructive-ish controls (disabling / deleting the
              pipeline) live apart from the routine configuration above. */}
          <div className="danger-zone">
            <h2 className="danger-zone-heading">Danger</h2>
            <PipelineRenameCard
              pipeline={pipeline}
              onChanged={onChange}
              can={canDo}
            />
            <PipelineEnabledToggle
              pipeline={pipeline}
              onChange={onChange}
              can={canDo}
            />
            <PipelineDeleteCard
              pipeline={pipeline}
              onDeleted={deletedInfo => setDeleted(deletedInfo)}
              can={canDo}
            />
          </div>
        </div>
      )}
    </>
  );
}

// The pipeline's DELETE card, in the Settings tab's Danger zone: a
// confirmation dialog requiring the pipeline's NAME to be typed (the name
// is shown in the dialog text so it can be copied and pasted). Deleting is a
// soft-delete: the pipeline disappears from the list and starts no new
// runs, but its definitions, runs, and history stay intact for a restore.
