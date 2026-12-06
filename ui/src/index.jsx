import React, {useEffect, useState} from 'react';
import {createRoot} from 'react-dom/client';
import {BaseStyles, Button, Select, ThemeProvider} from '@primer/react';
import {GitBranchIcon, PackageIcon, SyncIcon} from '@primer/octicons-react';
import './styles.css';

const THEME_STORAGE_KEY = 'cdrom-ui-color-mode';

function initialColorMode() {
  try {
    const stored = window.localStorage.getItem(THEME_STORAGE_KEY);
    return stored === 'light' || stored === 'dark' ? stored : 'auto';
  } catch {
    return 'auto';
  }
}

function App() {
  const [pipelines, setPipelines] = useState([]);
  const [status, setStatus] = useState('loading');
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);
  const [colorMode, setColorMode] = useState(initialColorMode);

  useEffect(() => {
    try {
      window.localStorage.setItem(THEME_STORAGE_KEY, colorMode);
    } catch {
      // Storage unavailable (private mode): the choice still applies this session.
    }
  }, [colorMode]);

  useEffect(() => {
    const controller = new AbortController();
    setStatus('loading');
    fetch('/api/pipelines', {signal: controller.signal})
      .then(response => {
        if (!response.ok) throw new Error(`Request failed (${response.status})`);
        return response.json();
      })
      .then(data => {
        if (!Array.isArray(data)) throw new Error('Unexpected response from the API');
        setPipelines(data);
        setStatus('ready');
      })
      .catch(reason => {
        if (reason.name === 'AbortError') return;
        setError(reason.message);
        setStatus('error');
      });
    return () => controller.abort();
  }, [revision]);

  return (
    <ThemeProvider colorMode={colorMode === 'dark' ? 'night' : colorMode === 'light' ? 'light' : 'auto'}>
      <BaseStyles>
        <div className="app-shell">
          <header className="topbar">
            <div className="brand"><span className="brand-mark"><PackageIcon size={20} /></span><span>cdrom</span><span className="brand-divider" /><span className="brand-subtitle">Delivery console</span></div>
            <div className="topbar-actions">
              <Select
                aria-label="Color theme"
                value={colorMode}
                onChange={event => setColorMode(event.target.value)}
              >
                <option value="auto">Auto</option>
                <option value="light">Light</option>
                <option value="dark">Dark</option>
              </Select>
            </div>
          </header>
          <div className="workspace">
            <aside className="sidebar" aria-label="Navigation">
              <span className="sidebar-heading">WORKSPACE</span>
              <div className="nav-current" aria-current="page"><GitBranchIcon size={16} /> Pipelines</div>
            </aside>
            <main className="main">
              <div className="page-heading">
                <div><div className="eyebrow">WORKSPACE / PIPELINES</div><h1>Pipelines</h1><p className="subtitle">Your delivery pipelines, in one place.</p></div>
                <Button leadingVisual={SyncIcon} onClick={() => setRevision(value => value + 1)} disabled={status === 'loading'}>Refresh</Button>
              </div>
              <div className="section-heading"><h2>All pipelines</h2>{status === 'ready' && <span className="count">{pipelines.length}</span>}</div>
              <section className="pipeline-list" aria-live="polite">
                {status === 'loading' && <div className="message">Loading pipelines...</div>}
                {status === 'error' && <div className="message error"><strong>Unable to load pipelines.</strong><span>{error}</span></div>}
                {status === 'ready' && pipelines.length === 0 && <div className="message empty"><span className="empty-icon"><GitBranchIcon size={20} /></span><strong>No pipelines yet</strong><span>Pipelines will appear here when they are created.</span></div>}
                {status === 'ready' && pipelines.map(pipeline => <div className="pipeline-row" key={pipeline.id}><span className="pipeline-icon"><GitBranchIcon size={16} /></span><div><strong>{pipeline.name}</strong>{pipeline.description && <p>{pipeline.description}</p>}</div><span className="pipeline-id">#{pipeline.id}</span></div>)}
              </section>
            </main>
          </div>
        </div>
      </BaseStyles>
    </ThemeProvider>
  );
}

createRoot(document.getElementById('root')).render(<App />);