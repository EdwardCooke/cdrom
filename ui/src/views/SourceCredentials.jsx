import React, {useEffect, useRef, useState} from 'react';
import {Banner, Button, TextInput, Textarea} from '@primer/react';
import {SelectPicker} from '../components/SelectPicker';
import SourceCredentialDeleteCard from '../components/SourceCredentialDeleteCard';
import {KeyIcon, PlusIcon, SyncIcon, TrashIcon, UploadIcon} from '@primer/octicons-react';
import {navigate, onRouteChange, parsePath} from '../lib/router';
import {apiFetch} from '../lib/session';

// Source credentials (F-21.3): named credentials that authenticate a fetch of
// a private source. The API surface: GET /api/source-credentials (list, secret
// material redacted), POST /api/source-credentials (create),
// PUT /api/source-credentials/{name} (update — a full replacement; the kind
// is immutable, the name can be renamed), DELETE /api/source-credentials/{name} (delete;
// refused while a source still names the credential).

const KINDS = [
  {value: 'git-ssh', label: 'Git SSH key'},
  {value: 'git-https', label: 'Git HTTPS (username + token)'},
  {value: 'http', label: 'HTTP (token / headers)'},
];

const KIND_LABELS = Object.fromEntries(KINDS.map(kind => [kind.value, kind.label]));

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

const credName = cred => field(cred, 'name', 'Name');
const credKind = cred => field(cred, 'kind', 'Kind');
const credPrefix = cred => field(cred, 'prefix', 'Prefix');
const credDescription = cred => field(cred, 'description', 'Description');
const credUsername = cred => field(cred, 'username', 'Username');
const credHeaders = cred => field(cred, 'headers', 'Headers') || [];

const REDACTED = '[REDACTED]';

// One http header row of the form: name, value, and a sensitive flag (a
// sensitive value is encrypted at rest and redacted on read).
function emptyHeader() {
  return {name: '', value: '', sensitive: false};
}

function CredentialForm({existing, onSaved, onCancel}) {
  // `existing` is either a credential object (from the loaded list) or a name
  // string (a direct visit / refresh to an edit URL, before the list has
  // loaded). The form is driven by `cred`: the object when we have it, else
  // null until the fetch-by-name below populates it.
  const initialCred = existing && typeof existing === 'object' ? existing : null;
  // The credential's NAME is stable regardless of whether `existing` arrives
  // as an object or a string; the fetch-by-name effect keys off this (not the
  // `existing` prop, whose TYPE flips when the list loads and would otherwise
  // re-trigger / abort the fetch mid-flight).
  const existingName = existing ? (typeof existing === 'object' ? credName(existing) : existing) : '';
  const [cred, setCred] = useState(initialCred);
  const [loadError, setLoadError] = useState('');
  const [name, setName] = useState(cred ? credName(cred) : '');
  const [kind, setKind] = useState(cred ? credKind(cred) : 'git-https');
  const [prefix, setPrefix] = useState(cred ? credPrefix(cred) || '' : '');
  const [description, setDescription] = useState(cred ? credDescription(cred) || '' : '');
  const [username, setUsername] = useState(cred ? credUsername(cred) || '' : '');
  const [token, setToken] = useState('');
  // The private key is uploaded as a file: `privateKey` holds the file's text
  // (read client-side) and `keyFileName` the chosen file's name for display.
  const [privateKey, setPrivateKey] = useState('');
  const [keyFileName, setKeyFileName] = useState('');
  const keyFileInput = useRef(null);
  const [hostKey, setHostKey] = useState('');
  const [headers, setHeaders] = useState(
    cred
      ? credHeaders(cred).map(header => ({
          name: field(header, 'name', 'Name') || '',
          // A redacted value means "unchanged": sending it back would store
          // the marker as the value, so leave it empty (the API replaces the
          // whole header list, so an unchanged sensitive header must be
          // re-entered to be kept — the form hints at this).
          value: field(header, 'value', 'Value') === REDACTED ? '' : field(header, 'value', 'Value') || '',
          sensitive: Boolean(field(header, 'sensitive', 'Sensitive')),
        }))
      : [],
  );

  // A direct visit / refresh to an edit URL may land before the credentials
  // list has loaded; fetch the named credential so the form is populated.
  // The effect keys off the stable NAME (not the `existing` prop, whose type
  // flips when the list loads) and skips once the credential is resolved, so
  // it runs exactly once per credential and never aborts a fetch mid-flight.
  // A transient failure (a 404 / network blip while the API settles on rapid
  // refreshes) is retried briefly before being surfaced.
  useEffect(() => {
    if (cred || !existingName) return;
    const controller = new AbortController();
    let attempts = 0;
    let timer = null;
    const load = () => {
      apiFetch(`/api/source-credentials/${encodeURIComponent(existingName)}`, {signal: controller.signal})
        .then(response => {
          if (!response.ok) throw Object.assign(new Error(`Request failed (${response.status})`), {status: response.status});
          return response.json();
        })
        .then(loaded => {
          setCred(loaded);
          setName(credName(loaded));
          setKind(credKind(loaded));
          setPrefix(credPrefix(loaded) || '');
          setDescription(credDescription(loaded) || '');
          setUsername(credUsername(loaded) || '');
          setHeaders(
            credHeaders(loaded).map(header => ({
              name: field(header, 'name', 'Name') || '',
              value: field(header, 'value', 'Value') === REDACTED ? '' : field(header, 'value', 'Value') || '',
              sensitive: Boolean(field(header, 'sensitive', 'Sensitive')),
            })),
          );
        })
        .catch(reason => {
          if (reason.name === 'AbortError') return;
          if (attempts < 3) {
            attempts += 1;
            timer = setTimeout(load, 150 * attempts);
            return;
          }
          setLoadError(reason.message);
        });
    };
    load();
    return () => {
      controller.abort();
      if (timer) clearTimeout(timer);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [existingName]);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  function updateHeader(index, patch) {
    setHeaders(current => current.map((header, i) => (i === index ? {...header, ...patch} : header)));
  }

  // Read the uploaded key file's text into state; the file itself is never
  // sent — only its contents (the API stores the key, not the file).
  function onKeyFileChange(event) {
    const file = event.target.files && event.target.files[0];
    if (!file) return;
    const reader = new FileReader();
    reader.onload = () => {
      setPrivateKey(String(reader.result || ''));
      setKeyFileName(file.name);
    };
    reader.onerror = () => setError('Could not read the selected key file.');
    reader.readAsText(file);
  }

  function clearKeyFile() {
    setPrivateKey('');
    setKeyFileName('');
    if (keyFileInput.current) keyFileInput.current.value = '';
  }

  async function submit(event) {
    event.preventDefault();
    setError('');
    const trimmedName = name.trim();
    if (!trimmedName) {
      setError('A credential name is required.');
      return;
    }
    if (kind === 'git-https' && !token.trim() && !existing) {
      setError('A git-https credential needs a token.');
      return;
    }
    if (kind === 'git-ssh' && !privateKey.trim() && !existing) {
      setError('A git-ssh credential needs a private key.');
      return;
    }
    const body = {
      kind,
      prefix: prefix.trim(),
      description: description.trim(),
      username: username.trim(),
    };
    // Secret material is only sent when the user typed a new value: the API
    // replaces the whole credential on update, so an empty field would wipe
    // the stored secret.
    if (token.trim()) body.token = token.trim();
    if (privateKey.trim()) body.private_key = privateKey.trim();
    if (hostKey.trim()) body.host_key = hostKey.trim();
    if (kind === 'http') {
      body.headers = headers
        .filter(header => header.name.trim())
        .map(header => ({name: header.name.trim(), value: header.value, sensitive: header.sensitive}));
    }
    setSubmitting(true);
    try {
      const response = await apiFetch(
        existing ? `/api/source-credentials/${encodeURIComponent(credName(existing))}` : '/api/source-credentials',
        {
          method: existing ? 'PUT' : 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({...body, name: trimmedName}),
        },
      );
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
    <>
    <form className="create-form" onSubmit={submit}>
      <div className="page-heading">
        <div>
          <div className="eyebrow">WORKSPACE / SOURCE CREDENTIALS / {existing ? 'EDIT' : 'NEW'}</div>
          <h1>{existing ? 'Edit credential' : 'New credential'}</h1>
          <p className="subtitle">
            {existing
              ? 'Update the credential. Secret fields left blank keep their stored values.'
              : 'A named credential authenticates a fetch of a private source.'}
          </p>
        </div>
        <Button onClick={onCancel} disabled={submitting}>Cancel</Button>
      </div>

      {error && <Banner variant="critical" title={error} onDismiss={() => setError("")}/>}
      {loadError && <Banner variant="critical" title={`Could not load this credential: ${loadError}`} onDismiss={() => setLoadError('')}/>}

      <div className="field">
        <label htmlFor="credential-name">Name</label>
        <TextInput
          id="credential-name"
          value={name}
          onChange={event => setName(event.target.value)}
          placeholder="e.g. github-readonly"
          required
        />
        {existing && <span className="field-hint">Names are case-insensitive; renaming re-points sources that name it.</span>}
      </div>

      <div className="field">
        <label htmlFor="credential-kind">Kind</label>
        <SelectPicker
          id="credential-kind"
          value={kind}
          onChange={event => setKind(event.target.value)}
          disabled={Boolean(existing)}
          options={KINDS.map(option => ({value: option.value, label: option.label}))}
        />
        {existing && <span className="field-hint">The kind is immutable.</span>}
      </div>

      <div className="field">
        <label htmlFor="credential-prefix">Prefix <span className="optional">(optional)</span></label>
        <TextInput
          id="credential-prefix"
          value={prefix}
          onChange={event => setPrefix(event.target.value)}
          placeholder="e.g. github.com/org"
        />
        <span className="field-hint">Matched against a source's reference; the longest matching prefix wins.</span>
      </div>

      <div className="field">
        <label htmlFor="credential-description">Description <span className="optional">(optional)</span></label>
        <Textarea
          id="credential-description"
          value={description}
          onChange={event => setDescription(event.target.value)}
          rows={2}
        />
      </div>

      {kind === 'git-https' && (
        <>
          <div className="field">
            <label htmlFor="credential-username">Username <span className="optional">(optional)</span></label>
            <TextInput id="credential-username" value={username} onChange={event => setUsername(event.target.value)} placeholder="e.g. bot"/>
            <span className="field-hint">May be empty for token-only auth.</span>
          </div>
          <div className="field">
            <label htmlFor="credential-token">Token</label>
            <TextInput
              id="credential-token"
              type="password"
              value={token}
              onChange={event => setToken(event.target.value)}
              placeholder={existing ? '•••••••• (stored — type to replace)' : 'e.g. a personal access token'}
            />
            <span className="field-hint">Encrypted at rest; never returned to the UI.</span>
          </div>
        </>
      )}

      {kind === 'git-ssh' && (
        <>
          <div className="field">
            <label htmlFor="credential-private-key-file">Private key (PEM file)</label>
            <div className="key-upload">
              {/* The native file input is visually hidden (it still works for
                  the file dialog and stays accessible); the themed Button
                  below is the only visible control. */}
              <input
                ref={keyFileInput}
                id="credential-private-key-file"
                type="file"
                accept=".pem,.key,*/*"
                onChange={onKeyFileChange}
                className="key-upload-input"
              />
              <Button
                leadingVisual={UploadIcon}
                onClick={() => keyFileInput.current && keyFileInput.current.click()}
              >
                {keyFileName ? 'Replace key…' : existing ? 'Upload key…' : 'Choose key file…'}
              </Button>
              {keyFileName ? (
                <span className="key-upload-name">
                  Replacing with <strong>{keyFileName}</strong>
                  <Button size="small" variant="invisible" leadingVisual={<TrashIcon size={14} />} onClick={clearKeyFile} aria-label="Remove key file">
                    Remove
                  </Button>
                </span>
              ) : existing ? (
                <span className="key-upload-status">A key is stored — upload a file to replace it.</span>
              ) : (
                <span className="key-upload-status">No key file chosen.</span>
              )}
            </div>
            <span className="field-hint">
              {existing
                ? 'Upload a key file to replace the stored key; leave empty to keep the stored key.'
                : 'Upload the private key file (PEM). It is read in the browser and encrypted at rest; never returned to the UI.'}
            </span>
          </div>
          <div className="field">
            <label htmlFor="credential-host-key">Host key <span className="optional">(optional)</span></label>
            <TextInput
              id="credential-host-key"
              value={hostKey}
              onChange={event => setHostKey(event.target.value)}
              placeholder="e.g. github.com ssh-ed25519 AAAA…"
            />
            <span className="field-hint">The expected host public key, for host-key verification.</span>
          </div>
        </>
      )}

      {kind === 'http' && (
        <div className="field">
          <label>Headers</label>
          {headers.map((header, index) => (
            <div className="header-row" key={index}>
              <TextInput
                aria-label={`Header ${index + 1} name`}
                value={header.name}
                onChange={event => updateHeader(index, {name: event.target.value})}
                placeholder="e.g. Authorization"
              />
              <TextInput
                aria-label={`Header ${index + 1} value`}
                type={header.sensitive ? 'password' : 'text'}
                value={header.value}
                onChange={event => updateHeader(index, {value: event.target.value})}
                placeholder={header.sensitive ? '••••••••  (stored — type to replace)' : 'value'}
              />
              <label className="header-sensitive">
                <input
                  type="checkbox"
                  checked={header.sensitive}
                  onChange={event => updateHeader(index, {sensitive: event.target.checked})}
                />
                sensitive
              </label>
              <Button size="small" variant="danger" onClick={() => setHeaders(current => current.filter((_, i) => i !== index))}>Remove</Button>
            </div>
          ))}
          <Button size="small" onClick={() => setHeaders(current => [...current, emptyHeader()])}>Add header</Button>
          <span className="field-hint">A sensitive header's value is encrypted at rest and redacted on read.</span>
        </div>
      )}

      <div className="form-actions">
        <Button type="submit" variant="primary" disabled={submitting}>
          {submitting ? 'Saving…' : existing ? 'Save credential' : 'Create credential'}
        </Button>
      </div>
    </form>
    {/* The DANGER ZONE, at the bottom like the pipeline settings page: the
        destructive delete lives apart from the routine configuration above.
        Rendered OUTSIDE the form (the delete card carries its own dialog). */}
    {existing && (
      <div className="danger-zone">
        <h2 className="danger-zone-heading">Danger</h2>
        <SourceCredentialDeleteCard
          name={existingName}
          onDeleted={() => onSaved()}
        />
      </div>
    )}
    </>
  );
}

function SourceCredentials() {
  const [credentials, setCredentials] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  // The sub-view (list / new / edit) lives in the URL pathname (clean URLs)
  // so a refresh or a copied URL returns to the same place.
  const [route, setRoute] = useState(() => parsePath(window.location.pathname));
  useEffect(() => onRouteChange(setRoute), []);
  const view = route.view === 'new' ? 'new' : route.view === 'edit' ? route.name : null;

  useEffect(() => {
    const controller = new AbortController();
    setStatus('loading');
    apiFetch('/api/source-credentials', {signal: controller.signal})
      .then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      })
      .then(data => {
        if (!Array.isArray(data)) throw new Error('Unexpected response from the API');
        setCredentials(data);
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
        setStatus('error');
      });
    return () => controller.abort();
  }, [revision]);

  if (view) {
    // For an edit, pass the credential from the loaded list when present;
    // otherwise pass its NAME so the form fetches it (a direct visit / refresh
    // to an edit URL can land before the list has loaded).
    const existing = view === 'new' ? null : credentials.find(cred => credName(cred) === view) || view;
    return (
      <CredentialForm
        existing={existing}
        onSaved={() => {
          navigate({page: 'credentials'});
          setRevision(value => value + 1);
        }}
        onCancel={() => navigate({page: 'credentials'})}
      />
    );
  }

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">WORKSPACE / SOURCE CREDENTIALS</div>
          <h1>Source credentials</h1>
          <p className="subtitle">Named credentials that authenticate private pipeline sources.</p>
        </div>
        <div className="heading-actions">
          <Button leadingVisual={PlusIcon} onClick={() => navigate({page: 'credentials', view: 'new'})}>New credential</Button>
          <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
        </div>
      </div>

      <div className="section-heading"><h2>All credentials</h2>{status === 'ready' && <span className="count">{credentials.length}</span>}</div>
      <section className="pipeline-list" aria-live="polite">
        {status === 'loading' && <div className="message">Loading credentials...</div>}
        {status === 'error' && <div className="message error"><strong>Unable to load credentials.</strong><span>{error}</span></div>}
        {status === 'ready' && credentials.length === 0 && (
          <div className="message empty">
            <span className="empty-icon"><KeyIcon size={20} /></span>
            <strong>No credentials yet</strong>
            <span>Create a credential to authenticate a private git repository or HTTP source.</span>
          </div>
        )}
        {status === 'ready' && credentials.map(cred => {
          const name = credName(cred);
          const kind = credKind(cred);
          const headers = credHeaders(cred);
          return (
            <div className="pipeline-row credential-row row-linked" key={name}>
              <span className="pipeline-icon"><KeyIcon size={16} /></span>
              <div className="credential-main">
                {/* STRETCHED LINK (the pipelines-list pattern): the NAME is a
                    real anchor (modifier-clicks / middle-click work), stretched
                    over the WHOLE ROW by ::after — the pointer target is the
                    entire row. Plain left-clicks are intercepted for SPA-speed
                    navigation. */}
                <a
                  className="stretch-link"
                  href={`/credentials/${encodeURIComponent(name)}`}
                  onClick={event => {
                    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                    event.preventDefault();
                    navigate({page: 'credentials', view: 'edit', name});
                  }}
                >
                  <strong>{name}</strong>
                </a>
                <div className="source-meta">
                  <span className="kind-chip">{KIND_LABELS[kind] || kind}</span>
                  {credPrefix(cred) && <span className="source-credential">prefix: {credPrefix(cred)}</span>}
                  {credUsername(cred) && <span className="source-credential">user: {credUsername(cred)}</span>}
                  {kind === 'http' && headers.length > 0 && <span className="source-credential">{headers.length} header(s)</span>}
                  {credDescription(cred) && <span className="source-credential">{credDescription(cred)}</span>}
                </div>
              </div>
            </div>
          );
        })}
      </section>
    </>
  );
}

export default SourceCredentials;