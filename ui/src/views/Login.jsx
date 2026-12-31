import React, {useEffect, useRef, useState} from 'react';
import {Button, TextInput} from '@primer/react';
import {GlobeIcon, KeyIcon, OrganizationIcon, ShieldIcon} from '@primer/octicons-react';
import {field} from '../lib/log-utils';
import {beginLogin, finishLogin, saveToken} from '../lib/session';

// The sign-in CHOOSER: when OIDC is enabled and no provider is flagged
// auto_login, the UI shows one button per provider that opted into the
// sign-in page (show_in_ui), each branded with its display name, icon, and
// description. Clicking one starts the authorization-code + PKCE flow for
// that provider. Exactly one auto_login provider skips this page entirely
// (App redirects straight to it); multiple flags fall back to the choice.
//
// Props: onSignedIn(returnTo) — called after a successful callback exchange
// (the App stores the token and lands on returnTo). The chooser itself
// never renders when auth is disabled (App gates on systemInfo first).
// userpass (systemInfo.auth.userpass) adds the username/password form
// below the provider buttons.
export default function Login({userpass = false, onSignedIn}) {
  const [providers, setProviders] = useState(null);
  const [error, setError] = useState('');

  useEffect(() => {
    const controller = new AbortController();
    fetch('/api/auth/oidc?list=1', {signal: controller.signal})
      .then(response => (response.ok ? response.json() : []))
      .then(data => setProviders(Array.isArray(data) ? data : []))
      .catch(reason => {
        if (reason.name !== 'AbortError') setError('Could not load sign-in providers.');
      });
    return () => controller.abort();
  }, []);

  const visible = (providers || []).filter(provider => field(provider, 'show_in_ui', 'ShowInUI', 'showInUI') !== false);

  return (
    <div className="login-shell">
      <div className="login-card">
        <div className="brand login-brand">
          <span className="brand-mark"><KeyIcon size={20} /></span>
          <span>cdrom</span>
          <span className="brand-divider" />
          <span className="brand-subtitle">Delivery console</span>
        </div>
        {error && <div className="message error login-message"><span>{error}</span></div>}
        {providers === null && !error && <div className="message login-message">Loading sign-in providers...</div>}
        {visible.length > 0 && (
          <div className="login-providers">
            {visible.map(provider => {
              const name = field(provider, 'name', 'Name') || 'provider';
              const displayName = field(provider, 'display_name', 'DisplayName', 'displayName') || name;
              const description = field(provider, 'description', 'Description') || '';
              const icon = field(provider, 'icon', 'Icon') || '';
              return (
                <div className="login-provider" key={name}>
                  <Button
                    className="login-provider-button"
                    leadingVisual={providerIcon(icon)}
                    onClick={() => beginLogin(provider)}
                    aria-label={`Sign in with ${displayName}`}
                  >
                    {displayName}
                  </Button>
                  {description && <p className="login-provider-description">{description}</p>}
                </div>
              );
            })}
          </div>
        )}
        {userpass && <PasswordForm onSignedIn={onSignedIn} />}
      </div>
    </div>
  );
}

// PasswordForm signs in with a username/password (POST /api/login): the
// IdP mints the same OIDC token the provider flow returns, so the session
// is identical afterwards. Shown below the provider buttons when
// systemInfo reports userpass enabled.
function PasswordForm({onSignedIn}) {
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);

  const submit = async event => {
    event.preventDefault();
    setBusy(true);
    setError('');
    try {
      const response = await fetch('/api/login', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({username, password}),
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok) {
        setError(data.error || `Sign-in failed (${response.status})`);
        return;
      }
      if (!data.access_token) {
        setError('Sign-in returned no token.');
        return;
      }
      saveToken(data.access_token, Date.now() + Math.max(0, (data.expires_in || 0) * 1000), {
        kind: 'userpass',
        refreshToken: data.refresh_token || '',
      });
      if (typeof onSignedIn === 'function') onSignedIn('/');
      else window.location.assign('/');
    } catch {
      setError('Could not reach the server.');
    } finally {
      setBusy(false);
    }
  };

  return (
    <form className="login-password" onSubmit={submit}>
      <hr className="login-divider" />
      <div className="field">
        <label htmlFor="login-username">Username</label>
        <TextInput
          id="login-username"
          name="cdrom-username"
          autoComplete="username"
          value={username}
          onChange={event => setUsername(event.target.value)}
          placeholder="e.g. admin"
          required
        />
      </div>
      <div className="field">
        <label htmlFor="login-password">Password</label>
        <TextInput
          id="login-password"
          type="password"
          name="cdrom-password"
          autoComplete="current-password"
          value={password}
          onChange={event => setPassword(event.target.value)}
          placeholder="Your password"
          required
        />
      </div>
      {error && <div className="message error login-message"><span>{error}</span></div>}
      <Button type="submit" variant="primary" className="login-provider-button" disabled={busy}>
        {busy ? 'Signing in...' : 'Sign in with username and password'}
      </Button>
    </form>
  );
}

// providerIcon maps a provider's icon reference to a Primer octicon: a URL
// renders as an <img>, a known Octicon name renders as that icon, and
// anything else falls back to a generic key.
function providerIcon(icon) {
  if (!icon) return KeyIcon;
  if (/^(https?:\/\/|data:)/.test(icon)) {
    return <img className="login-provider-img" src={icon} alt="" aria-hidden="true" />;
  }
  switch (icon.toLowerCase()) {
    case 'shield': return ShieldIcon;
    case 'organization': return OrganizationIcon;
    case 'globe': return GlobeIcon;
    default: return KeyIcon;
  }
}

// AuthCallback completes the flow at /auth/callback: it exchanges the code
// and lands on the remembered destination. Errors render with a retry link
// back to the chooser.
export function AuthCallback({onSignedIn}) {
  const [status, setStatus] = useState('working');
  const [error, setError] = useState('');
  // Share ONE exchange across StrictMode's double effect invocation in
  // dev: the code is single-use, so a second finishLogin would burn it.
  // The first mount starts the promise; the second subscribes to the
  // same one instead of returning early (which stranded the first
  // mount's subscription when its cleanup flipped `cancelled`).
  const inflight = useRef(null);

  useEffect(() => {
    if (!inflight.current) {
      inflight.current = finishLogin(new URLSearchParams(window.location.search));
    }
    let cancelled = false;
    inflight.current
      .then(returnTo => {
        if (!cancelled) onSignedIn(returnTo);
      })
      .catch(reason => {
        if (!cancelled) {
          setError(reason.message || 'Sign-in failed.');
          setStatus('error');
        }
      });
    return () => { cancelled = true; };
  }, [onSignedIn]);

  if (status === 'working') {
    return (
      <div className="login-shell">
        <div className="login-card">
          <div className="message login-message">Completing sign-in...</div>
        </div>
      </div>
    );
  }
  return (
    <div className="login-shell">
      <div className="login-card">
        <h1>Sign-in failed</h1>
        <p className="subtitle">{error}</p>
        <div className="login-providers">
          <Button variant="primary" onClick={() => { window.location.assign('/login'); }}>Try again</Button>
        </div>
      </div>
    </div>
  );
}
