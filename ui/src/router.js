// A minimal path-based router (clean URLs, no fragment). The pathname encodes
// the app state:
//   /                      pipelines list
//   /pipelines/new         the new-pipeline form
//   /pipelines/<id>/source the pipelines list with pipeline <id>'s source expanded
//   /credentials           the credentials list
//   /credentials/new       the new-credential form
//   /credentials/<name>    the edit-credential form
//
// The pathname is the single source of truth: navigation pushes a new history
// entry, and a `popstate` listener (plus the notify() call in navigate, so
// programmatic navigations also notify listeners) drives the app. A static
// host must serve index.html for unknown paths (the dev server's
// historyApiFallback does this in development).

export const ROUTES = {
  pipelines: 'pipelines',
  newPipeline: 'pipelines/new',
  credentials: 'credentials',
  newCredential: 'credentials/new',
};

// Parse the current pathname into a route object.
export function parsePath(pathname) {
  const segments = (pathname || '').split('/').filter(Boolean);
  if (segments[0] === 'credentials') {
    if (segments[1] === 'new') return {page: 'credentials', view: 'new'};
    if (segments[1]) return {page: 'credentials', view: 'edit', name: decodeURIComponent(segments[1])};
    return {page: 'credentials', view: null};
  }
  // Default to the pipelines page.
  if (segments[0] === 'pipelines' && segments[1] === 'new') return {page: 'pipelines', view: 'new'};
  if (segments[0] === 'pipelines' && segments[1] && segments[2] === 'source') {
    return {page: 'pipelines', view: null, expanded: segments[1]};
  }
  return {page: 'pipelines', view: null, expanded: null};
}

// Build the pathname for a route object.
export function buildPath(route) {
  if (route.page === 'credentials') {
    if (route.view === 'new') return '/credentials/new';
    if (route.view === 'edit' && route.name) return `/credentials/${encodeURIComponent(route.name)}`;
    return '/credentials';
  }
  if (route.view === 'new') return '/pipelines/new';
  if (route.expanded) return `/pipelines/${route.expanded}/source`;
  return '/';
}

// Navigate to a route (pushes a history entry; listeners are notified).
export function navigate(route) {
  const next = buildPath(route);
  if (window.location.pathname !== next) window.history.pushState({}, '', next);
  notify();
}

// Subscribe to route changes; returns an unsubscribe function. Listeners fire
// on both browser back/forward (popstate) and programmatic navigate() calls.
const listeners = new Set();

function notify() {
  const route = parsePath(window.location.pathname);
  listeners.forEach(listener => listener(route));
}

export function onRouteChange(handler) {
  listeners.add(handler);
  const popListener = () => notify();
  window.addEventListener('popstate', popListener);
  return () => {
    listeners.delete(handler);
    window.removeEventListener('popstate', popListener);
  };
}