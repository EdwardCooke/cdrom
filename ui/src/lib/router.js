// A minimal path-based router (clean URLs, no fragment). The pathname encodes
// the app state:
//   /                      pipelines list
//   /overview              the pipeline overview (pipeline × environment
//                          deployment board)
//   /pipelines/new         the new-pipeline form
//   /pipelines/<id>        the pipeline VIEW page (tabs: Runs / Settings)
//   /pipelines/<id>/runs   legacy alias: the view page's Runs tab
//   /pipelines/<id>/source legacy alias: the view page's Settings tab
//   /pipelines/<id>/runs/<runId>[?step=<stem>] the run's LOGS page (its jobs,
//                                 approval gates, and actions); the optional
//                                 step query selects the job's step whose log
//                                 the viewer shows (shareable deep-links)
//   /credentials           the credentials list
//   /credentials/new       the new-credential form
//   /credentials/<name>    the edit-credential form
//   /users                 the users list
//   /users/new             the new-user form
//   /users/<id>            the edit-user form
//   /environments          the environments list
//   /environments/new     the new-environment form
//   /environments/<name>   the edit-environment form
//   /roles                 the roles list
//   /roles/new             the new-role form
//   /roles/<name>          the edit-role form
//   /service-accounts      the service-accounts list (non-human identities)
//   /service-accounts/new  the new-service-account form
//   /service-accounts/<id> the service-account detail / edit view
//   /auth                  the authentication / JWT claim-mapping view
//   /auth/scim             the SCIM key pool list
//   /auth/scim/<id>        one SCIM key's detail page
//   /login                 the sign-in provider chooser (OIDC enabled, no
//                          single auto_login provider)
//   /auth/callback         the OIDC redirect target (?code=&state=)
//
// The pathname is the single source of truth: navigation pushes a new history
// entry, and a `popstate` listener (plus the notify() call in navigate, so
// programmatic navigations also notify listeners) drives the app. A static
// host must serve index.html for unknown paths (the dev server's
// historyApiFallback does this in development).

export const ROUTES = {
  overview: 'overview',
  pipelines: 'pipelines',
  newPipeline: 'pipelines/new',
  viewPipeline: 'pipelines/:id',
  pipelineRuns: 'pipelines/:id/runs',
  runDetail: 'pipelines/:id/runs/:runId',
  credentials: 'credentials',
  newCredential: 'credentials/new',
  users: 'users',
  newUser: 'users/new',
  environments: 'environments',
  newEnvironment: 'environments/new',
  roles: 'roles',
  newRole: 'roles/new',
  serviceAccounts: 'service-accounts',
  newServiceAccount: 'service-accounts/new',
  auth: 'auth',
  login: 'login',
  authCallback: 'auth/callback',
};

// Parse the current location INTO a route object. The QUERY STRING is
// consulted for the run page's optional ?job=<id>&step=<stem> (the selected
// job + step — a shareable deep-link). The job id is REQUIRED for the link
// to be unambiguous: step names are only unique WITHIN a job, so a bare
// ?step= always lands on the first job. Every other route ignores it.
export function parseLocation(search) {
  const route = parsePath(window.location.pathname);
  if (route.view === 'run') {
    const params = new URLSearchParams(search || window.location.search);
    const job = params.get('job');
    if (job) route.job = job;
    const step = params.get('step');
    if (step) route.step = step;
  }
  return route;
}

// Parse the current pathname into a route object.
export function parsePath(pathname) {
  const segments = (pathname || '').split('/').filter(Boolean);
  if (segments[0] === 'credentials') {
    if (segments[1] === 'new') return {page: 'credentials', view: 'new'};
    if (segments[1]) return {page: 'credentials', view: 'edit', name: decodeURIComponent(segments[1])};
    return {page: 'credentials', view: null};
  }
  if (segments[0] === 'users') {
    if (segments[1] === 'new') return {page: 'users', view: 'new'};
    if (segments[1]) return {page: 'users', view: 'edit', id: decodeURIComponent(segments[1])};
    return {page: 'users', view: null};
  }
  if (segments[0] === 'environments') {
    if (segments[1] === 'new') return {page: 'environments', view: 'new'};
    if (segments[1]) return {page: 'environments', view: 'edit', name: decodeURIComponent(segments[1])};
    return {page: 'environments', view: null};
  }
  if (segments[0] === 'roles') {
    if (segments[1] === 'new') return {page: 'roles', view: 'new'};
    if (segments[1]) return {page: 'roles', view: 'edit', name: decodeURIComponent(segments[1])};
    return {page: 'roles', view: null};
  }
  if (segments[0] === 'service-accounts') {
    if (segments[1] === 'new') return {page: 'service-accounts', view: 'new'};
    if (segments[1]) return {page: 'service-accounts', view: 'edit', id: decodeURIComponent(segments[1])};
    return {page: 'service-accounts', view: null};
  }
  if (segments[0] === 'auth' && segments[1] === 'callback') return {page: 'auth-callback', view: null};
  if (segments[0] === 'auth' && segments[1] === 'scim' && segments[2]) return {page: 'auth', view: 'scim-detail', id: decodeURIComponent(segments[2])};
  if (segments[0] === 'auth' && segments[1] === 'scim') return {page: 'auth', view: 'scim'};
  if (segments[0] === 'auth') return {page: 'auth', view: null};
  if (segments[0] === 'login') return {page: 'login', view: null};
  if (segments[0] === 'overview') return {page: 'overview', view: null};
  // Default to the pipelines page.
  if (segments[0] === 'pipelines' && segments[1] === 'new') return {page: 'pipelines', view: 'new'};
  if (segments[0] === 'pipelines' && segments[1] && segments[2] === 'runs') {
    // /pipelines/<id>/runs is a LEGACY alias for the view page's Runs tab;
    // /pipelines/<id>/runs/<runId> drills into ONE run's LOGS page.
    if (!segments[3]) return {page: 'pipelines', view: 'view', id: decodeURIComponent(segments[1]), tab: 'runs'};
    return {page: 'pipelines', view: 'run', id: decodeURIComponent(segments[1]), runId: decodeURIComponent(segments[3])};
  }
  if (segments[0] === 'pipelines' && segments[1] && segments[2] === 'source') {
    // /pipelines/<id>/source is a LEGACY alias for the view page's Settings
    // tab (the pipeline source lives under Settings now).
    return {page: 'pipelines', view: 'view', id: decodeURIComponent(segments[1]), tab: 'settings'};
  }
  if (segments[0] === 'pipelines' && segments[1]) {
    // /pipelines/<id> is the pipeline VIEW page (tabs: Runs / Settings).
    return {page: 'pipelines', view: 'view', id: decodeURIComponent(segments[1]), tab: 'runs'};
  }
  return {page: 'pipelines', view: null};
}

// Build the pathname for a route object.
export function buildPath(route) {
  if (route.page === 'credentials') {
    if (route.view === 'new') return '/credentials/new';
    if (route.view === 'edit' && route.name) return `/credentials/${encodeURIComponent(route.name)}`;
    return '/credentials';
  }
  if (route.page === 'users') {
    if (route.view === 'new') return '/users/new';
    if (route.view === 'edit' && route.id) return `/users/${encodeURIComponent(route.id)}`;
    return '/users';
  }
  if (route.page === 'environments') {
    if (route.view === 'new') return '/environments/new';
    if (route.view === 'edit' && route.name) return `/environments/${encodeURIComponent(route.name)}`;
    return '/environments';
  }
  if (route.page === 'roles') {
    if (route.view === 'new') return '/roles/new';
    if (route.view === 'edit' && route.name) return `/roles/${encodeURIComponent(route.name)}`;
    return '/roles';
  }
  if (route.page === 'service-accounts') {
    if (route.view === 'new') return '/service-accounts/new';
    if (route.view === 'edit' && route.id) return `/service-accounts/${encodeURIComponent(route.id)}`;
    return '/service-accounts';
  }
  if (route.page === 'auth' && route.view === 'scim-detail' && route.id) return `/auth/scim/${encodeURIComponent(route.id)}`;
  if (route.page === 'auth' && route.view === 'scim') return '/auth/scim';
  if (route.page === 'auth') return '/auth';
  if (route.page === 'login') return '/login';
  if (route.page === 'auth-callback') return '/auth/callback';
  if (route.page === 'overview') return '/overview';
  if (route.view === 'new') return '/pipelines/new';
  if (route.view === 'view' && route.id) {
    // The canonical path is /pipelines/<id>; the tab is UI state carried in
    // the route object (defaults to Runs). Legacy aliases (/runs, /source)
    // still PARSE into this shape, but navigation emits the canonical form.
    return `/pipelines/${encodeURIComponent(route.id)}`;
  }
  if (route.view === 'run' && route.id && route.runId) {
    // The selected job + step ride as QUERY params (?job=<id>&step=<stem>) so
    // a link to a specific step's log is shareable AND unambiguous (step
    // names are only unique within a job); the base path stays canonical.
    const base = `/pipelines/${encodeURIComponent(route.id)}/runs/${encodeURIComponent(route.runId)}`;
    const params = new URLSearchParams();
    if (route.job) params.set('job', route.job);
    if (route.step) params.set('step', route.step);
    const query = params.toString();
    return query ? `${base}?${query}` : base;
  }
  return '/';
}

// Navigate to a route (pushes a history entry; listeners are notified).
export function navigate(route) {
  const next = buildPath(route);
  if (window.location.pathname + window.location.search !== next) window.history.pushState({}, '', next);
  notify();
}

// Subscribe to route changes; returns an unsubscribe function. Listeners fire
// on both browser back/forward (popstate) and programmatic navigate() calls.
const listeners = new Set();

function notify() {
  const route = parseLocation();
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