// The UI's OIDC session, powered by MSAL (@azure/msal-browser).
//
// MSAL owns the whole authorization-code + PKCE dance: it discovers the
// provider, builds the authorize URL, exchanges the code, caches the
// refresh token, and silently mints fresh tokens. The UI presents the
// ID TOKEN as the Bearer token (it carries the roles claim the API maps
// to Cdrom roles; the access token is a resource token for Graph/other
// APIs and has no roles). No session cookie: the token is the session.
//
// Two session kinds share this module:
//   - 'msal' — an OIDC provider login (any provider MSAL can discover:
//     Azure Entra, Keycloak, the built-in IdP). MSAL's cache holds the
//     account + refresh token; this module mirrors the current id_token
//     into localStorage so the auth gate and fetch seams can read it
//     synchronously.
//   - 'userpass' — username/password against the built-in IdP (POST
//     /api/login), which returns an access token + refresh token that
//     this module trades at POST /api/refresh.
//
// Access tokens are short-lived, so both kinds refresh proactively
// (shortly before expiry) and reactively on a 401.

import {PublicClientApplication, InteractionRequiredAuthError} from '@azure/msal-browser';

const TOKEN_STORAGE_KEY = 'cdrom-ui-token';
const PENDING_STORAGE_KEY = 'cdrom-ui-pending-login';
// Refresh this far ahead of expiry so a request never races the deadline.
const REFRESH_LEAD_MS = 60 * 1000;
// A refresh that fails transiently retries after this delay (bounded by
// the next proactive tick / 401 retry, so a blip costs one retry).
const REFRESH_RETRY_MS = 15 * 1000;

// ---------------------------------------------------------------------
// MSAL client (one per provider, lazily created + initialized)
// ---------------------------------------------------------------------

const msalClients = new Map();

// msalFor returns the initialized MSAL client for a discovery document
// (issuer + client_id + redirect_uri), or throws when initialization
// fails. Clients are cached by issuer+client_id.
async function msalFor(discovery) {
  const key = `${discovery.issuer}|${discovery.client_id}`;
  let client = msalClients.get(key);
  if (!client) {
    client = new PublicClientApplication({
      auth: {
        clientId: discovery.client_id,
        authority: discovery.issuer,
        redirectUri: discovery.redirect_uri || `${window.location.origin}/auth/callback`,
        // Query mode: the code lands in the URL query string, not the
        // fragment — the SPA router ignores the hash, and a fragment
        // response risks being consumed before the callback runs.
        OIDCOptions: {responseMode: 'query'},
      },
      cache: {cacheLocation: 'localStorage'},
    });
    msalClients.set(key, client);
    await client.initialize();
  }
  return client;
}

// rememberLogin stashes the post-login destination and the provider
// discovery (the callback lands on /auth/callback, then navigates here).
// localStorage, not sessionStorage: MSAL's loginRedirect clears the
// session store when it sets up the interaction, which would wipe a
// sessionStorage entry before the redirect even happens.
function rememberLogin(discovery, returnTo) {
  try {
    window.localStorage.setItem(PENDING_STORAGE_KEY, JSON.stringify({
      provider: discovery,
      returnTo: typeof returnTo === 'string' && returnTo.startsWith('/') ? returnTo : '/',
    }));
  } catch {
    // Storage unavailable: the callback defaults to /.
  }
}

function recallLogin() {
  try {
    const pending = JSON.parse(window.localStorage.getItem(PENDING_STORAGE_KEY) || 'null');
    window.localStorage.removeItem(PENDING_STORAGE_KEY);
    return pending || {};
  } catch {
    return {};
  }
}

// beginLogin starts the authorization-code + PKCE flow for a discovery
// document via MSAL (redirect). The callback route completes it.
export async function beginLogin(discovery, returnTo) {
  const client = await msalFor(discovery);
  // Remember BEFORE starting: loginRedirect navigates away, so anything
  // written after the call may never run.
  rememberLogin(discovery, returnTo);
  try {
    await client.loginRedirect({
      scopes: (discovery.scopes || []).filter(scope => scope !== 'offline_access'),
    });
  } catch (reason) {
    if (reason?.errorCode !== 'interaction_in_progress') throw reason;
    // A previous attempt left the interaction flag set (tab closed
    // mid-flow, or the callback never ran), so the redirect never left
    // the page. Drop just the flag (clearCache would wipe the pending
    // entry too) and try once more.
    try {
      const key = Object.keys(sessionStorage).find(k => k.endsWith('.interaction.status'));
      if (key) sessionStorage.removeItem(key);
    } catch {}
    await client.loginRedirect({
      scopes: (discovery.scopes || []).filter(scope => scope !== 'offline_access'),
    });
  }
}

// finishLogin completes the flow from the callback URL: MSAL handles the
// redirect response (validating state + PKCE), then the id_token is
// stored as the session. Returns the destination to land on.
export async function finishLogin(searchParams) {
  const result = await handleRedirect();
  if (!result) throw new Error('Sign-in did not complete');
  return result.returnTo;
}

// handleRedirect processes the provider's redirect response with MSAL
// and stores the resulting id_token. Returns {returnTo} on success,
// null when the URL carries no redirect response (plain page load).
export async function handleRedirect() {
  const pending = recallLogin();
  const discovery = pending.provider || readStored()?.provider;
  if (!discovery) return null;
  let client;
  try {
    client = await msalFor(discovery);
  } catch {
    return null;
  }
  // Process the response HERE on /auth/callback instead of navigating
  // back to the page that started the flow (the default): the callback
  // route is the one that can store the token and land the user.
  const result = await client.handleRedirectPromise({navigateToLoginRequestUrl: false});
  if (!result?.idToken) return null;
  saveToken(result.idToken, result.expiresOn, {kind: 'msal', provider: discovery});
  return {returnTo: pending.returnTo || '/'};
}

// ---------------------------------------------------------------------
// Token storage (mirror of the current id/access token)
// ---------------------------------------------------------------------

// saveToken persists the current token + expiry. For MSAL sessions the
// refresh token lives in MSAL's cache (kind 'msal'); for userpass it is
// stored here (kind 'userpass').
export function saveToken(token, expiresOn, meta = {}) {
  try {
    const previous = readStored();
    window.localStorage.setItem(TOKEN_STORAGE_KEY, JSON.stringify({
      accessToken: token,
      expiresAt: expiresOn instanceof Date ? expiresOn.getTime() : Number(expiresOn) || 0,
      refreshToken: meta.refreshToken || previous?.refreshToken || '',
      kind: meta.kind || previous?.kind || '',
      provider: meta.provider || previous?.provider || null,
    }));
  } catch {
    // Storage unavailable: the token still works for this page load via
    // memory only — acceptable degradation, not a failure.
  }
}

// getToken returns the stored access token, or '' when none is stored or
// it has expired.
export function getToken() {
  const stored = readStored();
  if (!stored?.accessToken) return '';
  if (stored.expiresAt && stored.expiresAt <= Date.now()) return '';
  return stored.accessToken;
}

// hasSession reports whether a usable session exists: a live access
// token, or a refresh token that can mint one (MSAL cache or stored).
export function hasSession() {
  const stored = readStored();
  if (!stored) return false;
  if (stored.accessToken && (!stored.expiresAt || stored.expiresAt > Date.now())) return true;
  if (stored.kind === 'msal') return true; // MSAL's cache holds the account
  return Boolean(stored.refreshToken);
}

// clearToken drops the stored token (sign out).
export function clearToken() {
  try { window.localStorage.removeItem(TOKEN_STORAGE_KEY); } catch {}
}

// readStored parses the stored token set (null when absent/corrupt).
function readStored() {
  try {
    return JSON.parse(window.localStorage.getItem(TOKEN_STORAGE_KEY) || 'null');
  } catch {
    return null;
  }
}

// ---------------------------------------------------------------------
// Refresh
// ---------------------------------------------------------------------

// refreshPromise coalesces concurrent refresh attempts into one request.
let refreshPromise = null;

// refreshSession mints a fresh token for the current session and stores
// it. Returns true when a live token is held afterwards.
export async function refreshSession() {
  if (refreshPromise) return refreshPromise;
  const stored = readStored();
  if (!stored) return false;
  refreshPromise = (async () => {
    try {
      if (stored.kind === 'msal') return await refreshMsal(stored);
      if (stored.kind === 'userpass') return await refreshUserpass(stored);
      return Boolean(getToken());
    } catch {
      return Boolean(getToken());
    } finally {
      refreshPromise = null;
    }
  })();
  return refreshPromise;
}

// refreshMsal silently acquires a fresh id_token from MSAL (it trades
// the cached refresh token itself). An InteractionRequiredAuthError
// means the session truly ended (refresh token expired) — drop it.
async function refreshMsal(stored) {
  if (!stored.provider) return Boolean(getToken());
  const client = await msalFor(stored.provider);
  const accounts = client.getAllAccounts();
  if (accounts.length === 0) {
    clearToken();
    return false;
  }
  try {
    const result = await client.acquireTokenSilent({
      account: accounts[0],
      scopes: (stored.provider?.scopes || []).filter(scope => scope !== 'offline_access'),
      forceRefresh: true,
    });
    if (result?.idToken) {
      saveToken(result.idToken, result.expiresOn, {kind: 'msal', provider: stored.provider});
      return true;
    }
    return Boolean(getToken());
  } catch (reason) {
    if (reason instanceof InteractionRequiredAuthError) {
      clearToken();
      return false;
    }
    return Boolean(getToken());
  }
}

// refreshUserpass trades the stored refresh token at POST /api/refresh.
async function refreshUserpass(stored) {
  if (!stored.refreshToken) return Boolean(getToken());
  const response = await fetch('/api/refresh', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({refresh_token: stored.refreshToken}),
  });
  if (response.ok) {
    const set = await response.json();
    if (set.access_token) {
      saveToken(set.access_token, Date.now() + Math.max(0, (set.expires_in || 0) * 1000), {
        kind: 'userpass',
        refreshToken: set.refresh_token || stored.refreshToken,
      });
      return true;
    }
  }
  if (response.status === 401 || response.status === 404) {
    clearToken();
    return false;
  }
  return Boolean(getToken());
}

// ensureFreshToken refreshes when the access token is expired or within
// the lead window, then returns the current access token ('' when none).
export async function ensureFreshToken() {
  const stored = readStored();
  if (!stored) return '';
  if (stored.accessToken && stored.expiresAt && stored.expiresAt - Date.now() > REFRESH_LEAD_MS) {
    return stored.accessToken;
  }
  await refreshSession();
  return getToken();
}

// apiFetch is fetch with the Bearer token attached when one is stored.
// Views use it instead of bare fetch so every request carries the session.
// A 401 retries once with a fresh token (the access token may have lapsed
// mid-flight); a second 401 is returned as-is.
export async function apiFetch(input, init = {}) {
  const token = await ensureFreshToken();
  const headers = new Headers(init.headers || {});
  if (token && !headers.has('Authorization')) headers.set('Authorization', `Bearer ${token}`);
  const response = await fetch(input, {...init, headers});
  if (response.status !== 401) return response;
  const fresh = await refreshSession();
  if (!fresh) return response;
  const retryHeaders = new Headers(init.headers || {});
  const newToken = getToken();
  if (newToken && !retryHeaders.has('Authorization')) retryHeaders.set('Authorization', `Bearer ${newToken}`);
  return fetch(input, {...init, headers: retryHeaders});
}

// startSessionKeeper refreshes the access token proactively, shortly
// before it expires, while the tab is open. Returns a stop function.
export function startSessionKeeper() {
  let timer = null;
  const schedule = () => {
    const stored = readStored();
    if (!stored || !stored.expiresAt) return;
    const delay = Math.max(REFRESH_RETRY_MS, stored.expiresAt - Date.now() - REFRESH_LEAD_MS);
    timer = setTimeout(async () => {
      await refreshSession();
      schedule();
    }, delay);
  };
  schedule();
  return () => { if (timer) clearTimeout(timer); };
}

// connectWebSocket opens a /api/ws socket (refreshing the access token
// first, so a lapsed token does not open a dead socket) and reopens it
// with a fresh token when it drops — a long-lived page therefore survives
// access-token expiries without a manual reload. Returns a close function.
export function connectWebSocket(onMessage) {
  let socket = null;
  let closed = false;
  let retryTimer = null;
  const open = async () => {
    if (closed) return;
    await ensureFreshToken();
    if (closed) return;
    try {
      socket = new WebSocket(apiWebSocketURL());
    } catch {
      return;
    }
    socket.onmessage = onMessage;
    socket.onclose = () => {
      if (!closed) retryTimer = setTimeout(open, 2000);
    };
    socket.onerror = () => { try { socket.close(); } catch {} };
  };
  open();
  return () => {
    closed = true;
    if (retryTimer) clearTimeout(retryTimer);
    try { socket?.close(); } catch {}
  };
}

// apiWebSocketURL builds a /api/ws URL carrying the token as ?token= (the
// handshake cannot set headers; the API's bearer parser accepts the query
// form). Callers should await ensureFreshToken() first so a lapsed token
// does not open a dead socket.
export function apiWebSocketURL() {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const url = new URL(`${protocol}//${window.location.host}/api/ws`);
  const token = getToken();
  if (token) url.searchParams.set('token', token);
  return url.toString();
}
