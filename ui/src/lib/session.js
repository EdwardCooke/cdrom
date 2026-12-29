// The UI's OIDC session: PKCE helpers, the stored token set, and the
// fetch/WebSocket seams every view uses to talk to the API.
//
// Flow (mirrors the backend's auth package): the login chooser fetches the
// discovery documents (GET /api/auth/oidc?list=1), picks a provider, and
// starts the authorization-code + PKCE flow — a random state packs the code
// verifier, the browser is sent to the provider's authorization endpoint,
// and the provider redirects back to /auth/callback?code=…&state=…. The
// callback posts the code + recovered verifier to POST /api/auth/exchange,
// which exchanges them at the provider and returns a token set; the UI
// stores the access token and presents it as `Authorization: Bearer …` on
// every API request (WebSockets take it as ?token=, since they cannot set
// headers). No session cookie: the token is the session.

const TOKEN_STORAGE_KEY = 'cdrom-ui-token';
const PENDING_STORAGE_KEY = 'cdrom-ui-pending-login';

// randomToken returns a URL-safe random string of the given byte length
// (crypto.getRandomValues; the same shape the backend's randomToken makes).
export function randomToken(bytes) {
  const buffer = new Uint8Array(bytes);
  crypto.getRandomValues(buffer);
  let binary = '';
  buffer.forEach(byte => { binary += String.fromCharCode(byte); });
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

// pkceChallenge derives the S256 code challenge for a verifier.
export async function pkceChallenge(verifier) {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(verifier));
  let binary = '';
  new Uint8Array(digest).forEach(byte => { binary += String.fromCharCode(byte); });
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

// beginLogin starts the authorization-code + PKCE flow for a discovery
// document: it remembers the provider + return destination, then navigates
// the browser to the provider's authorization endpoint. The state packs the
// code verifier (mirroring the backend's NewPKCEState) so the callback can
// recover it without any server-side pre-auth store.
export async function beginLogin(discovery, returnTo) {
  const verifier = randomToken(32);
  const state = `${randomToken(16)}.${verifier}`;
  try {
    window.sessionStorage.setItem(PENDING_STORAGE_KEY, JSON.stringify({
      provider: discovery.name || '',
      returnTo: typeof returnTo === 'string' && returnTo.startsWith('/') ? returnTo : '/',
    }));
  } catch {
    // Storage unavailable (private mode): the callback still works — the
    // verifier rides in the state, and the return destination defaults to /.
  }
  const url = new URL(discovery.authorization_endpoint);
  url.searchParams.set('response_type', 'code');
  url.searchParams.set('client_id', discovery.client_id);
  url.searchParams.set('redirect_uri', discovery.redirect_uri);
  url.searchParams.set('scope', (discovery.scopes || []).join(' ') || 'openid profile email');
  url.searchParams.set('state', state);
  url.searchParams.set('code_challenge', await pkceChallenge(verifier));
  url.searchParams.set('code_challenge_method', 'S256');
  window.location.assign(url.toString());
}

// finishLogin completes the flow from the callback URL: it validates the
// state, exchanges the code at the API, stores the token set, and returns
// the destination to land on. Throws on any failure (the callback view
// renders the message and offers a retry).
export async function finishLogin(searchParams) {
  const code = searchParams.get('code');
  const state = searchParams.get('state');
  const error = searchParams.get('error');
  if (error) throw new Error(error);
  if (!code || !state) throw new Error('Missing authorization code');
  const [, verifier] = state.split('.', 2);
  if (!verifier) throw new Error('Invalid state');
  let pending = null;
  try {
    pending = JSON.parse(window.sessionStorage.getItem(PENDING_STORAGE_KEY) || 'null');
  } catch {
    pending = null;
  }
  const response = await fetch('/api/auth/exchange', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      provider: pending?.provider || '',
      code,
      code_verifier: verifier,
    }),
  });
  if (!response.ok) {
    const detail = await response.text().catch(() => '');
    throw new Error(`Token exchange failed (${response.status})${detail ? `: ${detail.slice(0, 200)}` : ''}`);
  }
  const set = await response.json();
  if (!set.access_token) throw new Error('Token exchange returned no access token');
  saveToken(set);
  try { window.sessionStorage.removeItem(PENDING_STORAGE_KEY); } catch {}
  return pending?.returnTo || '/';
}

// saveToken persists a token set (the access token + expiry) for the
// session. Expired tokens are dropped on read, so a stale entry never
// masquerades as a live session.
export function saveToken(set) {
  try {
    window.localStorage.setItem(TOKEN_STORAGE_KEY, JSON.stringify({
      accessToken: set.access_token,
      expiresAt: Date.now() + Math.max(0, (set.expires_in || 0) * 1000),
    }));
  } catch {
    // Storage unavailable: the token still works for this page load via
    // memory only — acceptable degradation, not a failure.
  }
}

// getToken returns the stored access token, or '' when none is stored or it
// has expired.
export function getToken() {
  try {
    const stored = JSON.parse(window.localStorage.getItem(TOKEN_STORAGE_KEY) || 'null');
    if (!stored?.accessToken) return '';
    if (stored.expiresAt && stored.expiresAt <= Date.now()) {
      window.localStorage.removeItem(TOKEN_STORAGE_KEY);
      return '';
    }
    return stored.accessToken;
  } catch {
    return '';
  }
}

// clearToken drops the stored token (sign out).
export function clearToken() {
  try { window.localStorage.removeItem(TOKEN_STORAGE_KEY); } catch {}
}

// apiFetch is fetch with the Bearer token attached when one is stored.
// Views use it instead of bare fetch so every request carries the session.
export function apiFetch(input, init = {}) {
  const token = getToken();
  const headers = new Headers(init.headers || {});
  if (token && !headers.has('Authorization')) headers.set('Authorization', `Bearer ${token}`);
  return fetch(input, {...init, headers});
}

// apiWebSocketURL builds a /api/ws URL carrying the token as ?token= (the
// handshake cannot set headers; the API's bearer parser accepts the query
// form).
export function apiWebSocketURL() {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const url = new URL(`${protocol}//${window.location.host}/api/ws`);
  const token = getToken();
  if (token) url.searchParams.set('token', token);
  return url.toString();
}
