// Package api implements the API/controller layer: an HTTP surface consumed
// by the UI that routes requests to the gRPC services. No business logic
// belongs here — it is a thin bridge between the UI and the service layer.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"

	"cdrom/internal/audit"
	"cdrom/internal/auth"
	"cdrom/internal/authz"
	"cdrom/internal/config"
	artifactspb "cdrom/internal/gen/cdrom/artifacts/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
	pipelinesourcepb "cdrom/internal/gen/cdrom/pipelinesource/v1"
	schedpb "cdrom/internal/gen/cdrom/scheduler/v1"
	"cdrom/internal/metrics"
	"cdrom/internal/secrets"
	"cdrom/internal/sourceref"
)

// F-27 approval-step identifiers (mirroring internal/stephandlers'
// ParamApprovers / ParamQuorum and executor.TypeApproval): the pipeline's
// default approver references and quorum depth are merged into an approval
// step's PARAMS under these keys at save time. Kept as locals here so the API
// does not import the step-handler or executor packages (the former pulls in
// os/exec).
const (
	paramKeyApprovers = "approvers"
	paramKeyQuorum    = "quorum"
	stepTypeApproval  = "approval"
)

// Clients are the gRPC clients the API bridges to.
type Clients struct {
	Database  dbpb.DatabaseClient
	Scheduler schedpb.SchedulerClient
	Artifacts artifactspb.ArtifactsClient
	// PipelineSource is the source-fetcher client (F-21.2) the API dials to
	// pull an externally-sourced pipeline's definition file (F-21.5.2). It is
	// nil in tests that do not exercise the sync routine; the sync routine
	// reports a clear error when it is nil.
	PipelineSource pipelinesourcepb.PipelineSourceClient
}

// Server is the HTTP API server.
type Server struct {
	clients Clients
	hub     *EventHub
	// webhookOIDC verifies the Bearer token a webhook caller presents against
	// a trigger's oidc_issuer and returns its flattened claims. It is the
	// production verifier by default; tests substitute a fake so the
	// claim-matching path can be exercised without a live identity provider.
	webhookOIDC webhookTokenVerifier
	// secretStore encrypts a pipeline's secret plaintexts on create/update and
	// decrypts them at dispatch (F-12). It is nil only in tests that do not
	// configure a store; in production the built-in AES store is always
	// available (falling back to an all-zero key when none is configured).
	secretStore secrets.Store
	// userpass proxies the UI's username/password requests (login, register,
	// user/role management) to the IdP, where the real logic lives. It is nil
	// when username/password authentication is disabled, in which case the
	// /api/login, /api/register, and /api/users endpoints respond 501.
	userpass UserPassClient
	// apikey proxies the UI's API-key management requests (F-25) to the IdP,
	// where the real logic (key generation, hashing, verification, and
	// lockout) lives. It is nil when API-key authentication is disabled, in
	// which case the /api/api-keys endpoints respond 501.
	apikey APIKeyClient
	// agentCredentials proxies the UI's agent-credential management requests
	// (F-30.2) to the IdP, where the real logic (signing, lifecycle
	// orchestration) lives. It is nil when the IdP is not wired, in which case
	// the /api/agents/{name}/credentials[...] endpoints respond 501.
	agentCredentials AgentCredentialClient
	// agentCredentialVerifier verifies an agent credential PRESENTED as the
	// request's Bearer token on the renew endpoint (F-30.2 Slice 3, the
	// self-service arm): the agent renews its OWN credential by presenting it.
	// Handler-local verification (the webhook-OIDC precedent), not a global
	// middleware branch. Nil when the IdP is not wired (the arm is inert).
	agentCredentialVerifier *AgentCredentialVerifier
	// serviceAccounts proxies the UI's service-account management requests
	// (F-26) to the IdP, where the real logic (key generation, salted hashing,
	// verification, and lockout) lives. It is nil when service-account
	// authentication is disabled, in which case the /api/service-accounts
	// endpoints respond 501.
	serviceAccounts ServiceAccountClient
	// scimKeys manages the SCIM connector key pool (F-28.2): the data plane
	// speaks to the Database service (rows + pool semantics) and derivation
	// detours to the IdP (the sole pepper-touching site). It is nil when the
	// pool is not wired, in which case the /api/scim/keys endpoints respond
	// 501.
	scimKeys ScimKeyClient
	// scimMappingGroups manages the named SCIM group→role mapping sets
	// (F-28.5): data plane over the Database service. Nil when not wired,
	// in which case the /api/scim/mappings endpoints respond 501.
	scimMappingGroups ScimMappingGroupClient
	// groupSvc bridges the read-only /api/groups admin surface (F-28.5
	// Slice 4) to the IdP's enriched group-detail RPCs. It is nil when the
	// IdP is not wired, in which case the endpoints respond 503 (component
	// degradation — the IdP is the group directory's home).
	groupSvc groupDetailsService
	// authz is the authorization engine (F-14, RBAC). It enforces role-based
	// access on the UI-facing HTTP surface: a request is allowed only if the
	// authenticated principal's roles grant the required permission (with a
	// scope that covers the target resource). It is nil when RBAC is not
	// enforced (authentication disabled), in which case requests act as a
	// synthetic admin.
	authz *authz.Engine
	// rbacEnabled reports whether role-based access control is enforced on the
	// UI-facing HTTP surface (authentication enabled). When false, requests
	// act as a synthetic admin (everything is allowed), so a local run with
	// authentication disabled keeps working.
	rbacEnabled bool
	// audit records an audit event (F-15) for each audited action the server
	// handles (a pipeline/run/job/secret/role/user mutation, an approval
	// decision, a login). It is nil when the audit log is not configured (or
	// in tests), in which case no audit events are recorded on the HTTP
	// surface.
	audit *audit.Recorder
	// metrics records the API's Prometheus metrics (F-20) on the UI HTTP
	// surface. It is used here to keep the live WebSocket client gauge
	// (cdrom_api_ws_clients) current; the request/duration and auth-failure
	// metrics are recorded by the middleware the binary wraps the handler
	// with. It is nil when metrics are disabled.
	metrics *metrics.APIMetrics
	// wsClients is the number of live WebSocket UI connections on this pod
	// (F-20). It is kept in sync by handleWebSocket (incremented on connect,
	// decremented on close) and mirrored to the cdrom_api_ws_clients gauge.
	wsClients atomic.Int64
	// idpSysDesc is the IdP client used to populate the `idp` segment of
	// GET /api/system/info (F-28.4 Slice 4). Nil in tests that do not wire it
	// (the segment then reports null). Attached via SetIdPSystemDescriber.
	idpSysDesc idpSystemDescriber
	// cfg is the API's configuration the server needs beyond its clients
	// (F-21.5.1): the system-default refresh interval and the global
	// periodic-refresh override gate. Populated via SetConfig; nil in tests
	// that do not exercise the cadence logic (the defaults floor sensibly).
	cfg *config.Config
	// resolver translates (namespace, name) to storage_object records and
	// drives the blob service by uid (F-21.6 storage redesign). Wired at
	// construction from the clients; the gRPC face shares the SAME instance
	// (GRPCServer.SetResolver).
	resolver *fileResolver
	// logger records the server's operational log lines (background loops,
	// sync diagnostics). Populated via SetLogger; falls back to slog.Default()
	// when unset.
	logger *slog.Logger
	// syncLocks serializes a pipeline's source syncs (F-21.5.2): one lazy
	// mutex per pipeline id (LoadOrStore), so two triggers (a periodic tick
	// and a run-kickoff refresh) cannot sync the same source concurrently.
	// Guarded implicitly by sync.Map's atomic ops; the mutexes themselves are
	// never freed (bounded by the number of sourced pipelines).
	syncLocks sync.Map
	// srcInFlight counts the source syncs currently in flight on this pod
	// (F-21.5.3): fed to the max-parallel throttle and mirrored to the
	// cdrom_api_source_sync_in_flight gauge. Initialized in New.
	srcInFlight *inFlightCounter
	// slowSyncWarner rate-limits the "a sync took longer than its own
	// interval" warning (F-21.5.3). Initialized in New.
	slowSyncWarner *slowSyncWarner
}

// SetConfig attaches the API's configuration (F-21.5.1): the system-default
// refresh interval and the global override gate the cadence resolution reads.
func (s *Server) SetConfig(cfg *config.Config) {
	s.cfg = cfg
}

// SetLogger attaches the server's operational logger (falls back to
// slog.Default() when unset).
func (s *Server) SetLogger(logger *slog.Logger) {
	if logger != nil {
		s.logger = logger
	}
}

// serverLogger returns the server's operational logger (slog.Default() when
// none was attached).
func (s *Server) serverLogger() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

// SetUserPassClient attaches the IdP username/password proxy client, enabling
// the /api/login, /api/register, and /api/users endpoints. When left nil the
// endpoints are disabled (they respond 501).
func (s *Server) SetUserPassClient(c UserPassClient) {
	s.userpass = c
}

// SetAPIKeyClient attaches the IdP API-key proxy client (F-25), enabling the
// /api/api-keys endpoints. When left nil the endpoints are disabled (they
// respond 501).
func (s *Server) SetAPIKeyClient(c APIKeyClient) {
	s.apikey = c
}

// SetAgentCredentialClient attaches the IdP agent-credential proxy client
// (F-30.2), enabling the /api/agents/{name}/credentials[...] endpoints. When
// left nil the endpoints are disabled (they respond 501).
func (s *Server) SetAgentCredentialClient(c AgentCredentialClient) {
	s.agentCredentials = c
}

// SetAgentCredentialVerifier attaches the verifier for the renew endpoint's
// SELF-SERVICE arm (F-30.2 Slice 3): an agent renews its own credential by
// presenting it as the Bearer token. When left nil the arm is inert and renew
// requires agents.can-manage.
func (s *Server) SetAgentCredentialVerifier(v *AgentCredentialVerifier) {
	s.agentCredentialVerifier = v
}

// SetServiceAccountClient attaches the IdP service-account proxy client (F-26),
// enabling the /api/service-accounts endpoints. When left nil the endpoints
// are disabled (they respond 501).
func (s *Server) SetServiceAccountClient(c ServiceAccountClient) {
	s.serviceAccounts = c
}

// SetScimKeyClient attaches the SCIM key pool client (F-28.2), enabling the
// /api/scim/keys endpoints (and the prune sweep). When left nil the endpoints
// are disabled (they respond 501).
func (s *Server) SetScimKeyClient(c ScimKeyClient) {
	s.scimKeys = c
}

// SetScimMappingGroupClient attaches the SCIM mapping-group client (F-28.5),
// enabling the /api/scim/mappings endpoints. When left nil the endpoints are
// disabled (they respond 501).
func (s *Server) SetScimMappingGroupClient(c ScimMappingGroupClient) {
	s.scimMappingGroups = c
}

// SetAuthz attaches the authorization engine (F-14, RBAC) and enables
// role-based access control on the UI-facing HTTP surface. When enabled, every
// request is checked against the authenticated principal's roles before the
// handler acts; a request the principal's roles do not permit is rejected with
// 403. When left unset (authentication disabled), requests act as a synthetic
// admin and RBAC is not enforced.
func (s *Server) SetAuthz(e *authz.Engine, enabled bool) {
	s.authz = e
	s.rbacEnabled = enabled
}

// SetMetrics attaches the API's Prometheus metric set (F-20). The HTTP server
// uses it to keep the live WebSocket client gauge (cdrom_api_ws_clients)
// current. When left nil (metrics disabled) the gauge is not updated.
func (s *Server) SetMetrics(m *metrics.APIMetrics) {
	s.metrics = m
}

// New creates an API server over the given gRPC clients. hub is the event
// hub that backs the /api/ws WebSocket endpoint; it may be nil to disable
// the WebSocket endpoint. secretStore (optional) is the store that
// encrypts/decrypts pipeline secrets (F-12); when omitted (or nil) the API
// cannot encrypt or decrypt secrets and rejects any pipeline that carries
// them (in production the built-in AES store is always supplied).
func New(clients Clients, hub *EventHub, secretStore ...secrets.Store) *Server {
	var store secrets.Store
	if len(secretStore) > 0 {
		store = secretStore[0]
	}
	s := &Server{
		clients:        clients,
		hub:            hub,
		webhookOIDC:    newWebhookOIDCVerifier(),
		secretStore:    store,
		srcInFlight:    &inFlightCounter{},
		slowSyncWarner: &slowSyncWarner{cooldown: srcSlowSyncWarnCooldown},
		// The (namespace, name) <-> storage_object bridge (F-21.6 storage
		// redesign). Wired from the clients at construction so the HTTP face
		// translates artifact/log traffic through the records + blob service.
		resolver: NewFileResolver(clients.Database, clients.Artifacts),
	}
	return s
}

// SetResolver replaces the HTTP face's file resolver (tests inject a fake).
func (s *Server) SetResolver(fr *fileResolver) {
	s.resolver = fr
}

// Handler builds the HTTP handler for the API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Pipelines (via the database service).
	mux.HandleFunc("POST /api/pipelines", s.createPipeline)
	mux.HandleFunc("GET /api/pipelines", s.listPipelines)
	mux.HandleFunc("GET /api/pipelines/{id}", s.getPipeline)
	mux.HandleFunc("PUT /api/pipelines/{id}", s.updatePipeline)
	// The LIGHTWEIGHT rename door: a body carrying ONLY the new name (no
	// definition body), so a cosmetic relabel does not churn the pipeline's
	// version history the way a full PUT does.
	mux.HandleFunc("PATCH /api/pipelines/{id}", s.patchPipeline)
	// Soft-delete + restore: a deleted pipeline disappears from the list and
	// starts no new runs, but its definitions, runs, and history stay intact
	// until restored.
	mux.HandleFunc("DELETE /api/pipelines/{id}", s.deletePipeline)
	mux.HandleFunc("POST /api/pipelines/{id}/restore", s.restorePipeline)

	// Pipeline runs (F-07): triggering a pipeline creates a run and its job
	// instances (via the scheduler); runs are listed and fetched via the
	// database service.
	mux.HandleFunc("POST /api/pipelines/{id}/runs", s.createRun)
	mux.HandleFunc("GET /api/pipelines/{id}/runs", s.listRuns)
	mux.HandleFunc("GET /api/runs/{id}", s.getRun)
	mux.HandleFunc("PUT /api/runs/{id}", s.updateRun)
	// Restoration (F-22): the MANUAL door — a user re-executes the suffix of
	// the pipeline's latest successful run from a named cut point.
	mux.HandleFunc("POST /api/pipelines/{id}/restart", s.restartPipeline)

	// Pipeline versions (F-11): each change to a pipeline produces a new
	// version; a run is bound to the version that was active when it started.
	// Versions are listed and fetched via the database service.
	mux.HandleFunc("GET /api/pipelines/{id}/versions", s.listPipelineVersions)
	mux.HandleFunc("GET /api/pipelines/{id}/versions/{version}", s.getPipelineVersion)

	// Export (F-21.1.4): renders the pipeline's current compiled definition
	// back into the file format (YAML); the exported file re-imports
	// equivalently (round-trip).
	mux.HandleFunc("GET /api/pipelines/{id}/export", s.exportPipeline)

	// Webhook trigger (F-09): an external POST (authenticated with the
	// pipeline's webhook trigger secret) starts a run, passing the request's
	// JSON body as run parameters.
	mux.HandleFunc("POST /api/pipelines/{id}/webhook", s.webhook)

	// Pipeline source (F-21.5.1, minimal slice for F-21.3): where a pipeline
	// is pulled from (a kind, a reference, a schedule, and a credential name).
	// Attaching requires pipelines.can-edit; reading the source + its last
	// sync state requires pipelines.can-view; a refresh runs the sync routine
	// (select + decrypt the credential, dial the fetcher, record the outcome).
	mux.HandleFunc("GET /api/pipeline-sources", s.listPipelineSources)
	mux.HandleFunc("POST /api/pipelines/{id}/source", s.attachPipelineSource)
	mux.HandleFunc("GET /api/pipelines/{id}/source", s.getPipelineSource)
	mux.HandleFunc("DELETE /api/pipelines/{id}/source", s.detachPipelineSource)
	mux.HandleFunc("POST /api/pipelines/{id}/source/refresh", s.refreshPipelineSource)

	// Jobs (via the scheduler service).
	mux.HandleFunc("POST /api/jobs", s.submitJob)
	mux.HandleFunc("GET /api/jobs", s.listJobs)
	mux.HandleFunc("GET /api/jobs/{id}", s.getJob)
	mux.HandleFunc("POST /api/jobs/{id}/cancel", s.cancelJob)
	mux.HandleFunc("POST /api/jobs/{id}/rerun", s.rerunJob)
	// Approval gates (F-13): an authorized user approves or rejects a job that
	// is awaiting approval. The actor (the authenticated user) and an optional
	// reason are recorded on the job.
	mux.HandleFunc("POST /api/jobs/{id}/approve", s.approveJob)
	mux.HandleFunc("POST /api/jobs/{id}/reject", s.rejectJob)

	// Agents (via the scheduler service).
	mux.HandleFunc("GET /api/agents", s.listAgents)

	// Pending queue (F-16): the jobs waiting to run (with the resource(s)
	// blocking each), the per-group and global load, and the per-key load,
	// via the database service.
	mux.HandleFunc("GET /api/queue", s.getQueue)

	// Concurrency limits (F-16): the regex-based global / per-group / per-key
	// caps that bound how much runs in parallel. They are stored in the
	// database (not configuration) so they can be edited at runtime without a
	// redeployment. Listing requires concurrency-limits.can-view; create,
	// update, and delete require concurrency-limits.can-manage.
	mux.HandleFunc("GET /api/concurrency-limits", s.listConcurrencyLimits)
	mux.HandleFunc("POST /api/concurrency-limits", s.createConcurrencyLimit)
	mux.HandleFunc("PUT /api/concurrency-limits/{id}", s.updateConcurrencyLimit)
	mux.HandleFunc("DELETE /api/concurrency-limits/{id}", s.deleteConcurrencyLimit)

	// Environments (F-17): named deployment targets that group execution
	// targets and carry the deployment policy (an approval gate and an
	// automatic/manual automation policy). They are stored in the database
	// (not configuration) so they can be edited at runtime without a
	// redeployment. Listing and fetching require environments.can-view; create,
	// update, and delete require environments.can-manage.
	// Deployment overview: one aggregated response for the pipeline ×
	// environment board (computed by the Database service's Overview RPC).
	mux.HandleFunc("GET /api/overview", s.overview)
	mux.HandleFunc("GET /api/environments", s.listEnvironments)
	mux.HandleFunc("POST /api/environments", s.createEnvironment)
	mux.HandleFunc("PUT /api/environments/order", s.reorderEnvironments)
	mux.HandleFunc("GET /api/environments/{name}", s.getEnvironment)
	mux.HandleFunc("PUT /api/environments/{name}", s.updateEnvironment)
	mux.HandleFunc("DELETE /api/environments/{name}", s.deleteEnvironment)
	mux.HandleFunc("POST /api/environments/{name}/restore", s.restoreEnvironment)
	mux.HandleFunc("GET /api/environments/{name}/deleted", s.getDeletedEnvironment)
	// Agent groups (F-29): named groups of long-lived agents that carry
	// labels. They are stored in the database and managed here, so the UI can
	// label a group at runtime without a redeployment. Viewing requires
	// agent-groups.can-view; create/update/delete require
	// agent-groups.can-manage.
	mux.HandleFunc("GET /api/agent-groups", s.listAgentGroups)
	mux.HandleFunc("POST /api/agent-groups", s.createAgentGroup)
	mux.HandleFunc("GET /api/agent-groups/{name}", s.getAgentGroup)
	mux.HandleFunc("PUT /api/agent-groups/{name}", s.updateAgentGroup)
	mux.HandleFunc("DELETE /api/agent-groups/{name}", s.deleteAgentGroup)
	// SSH known hosts (F-21.2.4.1): runtime-managed SSH host keys the
	// source-fetcher uses to verify a git-ssh server's host key. They are
	// stored in the database and managed here, so the UI can add a key for a
	// self-hosted or corporate-firewalled git host at runtime without a
	// redeployment. Listing requires ssh-known-hosts.can-view; create and
	// delete require ssh-known-hosts.can-manage.
	mux.HandleFunc("GET /api/ssh-known-hosts", s.listSSHKnownHosts)
	mux.HandleFunc("POST /api/ssh-known-hosts", s.createSSHKnownHost)
	mux.HandleFunc("DELETE /api/ssh-known-hosts/{id}", s.deleteSSHKnownHost)
	// Source credentials (F-21.3): named, database-stored credentials that
	// authenticate a fetch of a private source. They are matched to a source by
	// the longest matching prefix (or an explicit credential name) and their
	// secret material is encrypted at rest (F-12) when marked sensitive.
	// Listing requires source-credentials.can-view; create/update/delete
	// require source-credentials.can-manage.
	mux.HandleFunc("GET /api/source-credentials", s.listSourceCredentials)
	mux.HandleFunc("POST /api/source-credentials", s.createSourceCredential)
	mux.HandleFunc("GET /api/source-credentials/{name}", s.getSourceCredential)
	mux.HandleFunc("PUT /api/source-credentials/{name}", s.updateSourceCredential)
	mux.HandleFunc("DELETE /api/source-credentials/{name}", s.deleteSourceCredential)
	// Proceed (F-17): release a run (or a single job) held by a `manual`
	// environment. It requires runs.can-proceed.
	mux.HandleFunc("POST /api/runs/{id}/proceed", s.proceedRun)
	mux.HandleFunc("POST /api/jobs/{id}/proceed", s.proceedJob)

	// Artifacts (via the artifacts service).
	mux.HandleFunc("GET /api/jobs/{id}/artifacts", s.listJobArtifacts)

	// Package registry (F-21.6): publishing a version into the reserved
	// "packages" namespace (packages.can-publish), browsing/downloading the
	// registry (packages.can-view), and promoting an artifact between
	// namespaces (packages.can-promote — the former F-19 operation).
	mux.HandleFunc("POST /api/packages", s.publishPackage)
	mux.HandleFunc("GET /api/packages", s.listPackages)
	mux.HandleFunc("GET /api/packages/{name}", s.getPackage)
	mux.HandleFunc("GET /api/packages/{name}/{version}/contents", s.getPackageContents)
	mux.HandleFunc("POST /api/artifacts/promote", s.promoteArtifact)

	// Job logs (via the artifacts service). A job's logs are stored as one
	// file per step (<step-name>.log) plus a combined job.log.
	mux.HandleFunc("GET /api/jobs/{id}/logs", s.listJobLogs)
	mux.HandleFunc("GET /api/jobs/{id}/logs/{name}", s.getJobLog)

	// Secrets (F-12): an authenticated user encrypts a value through the API's
	// secret store. The returned ciphertext is what a pipeline's secret
	// declaration stores; the plaintext is never persisted or returned.
	mux.HandleFunc("POST /api/secrets/encrypt", s.encryptSecret)

	// Audit log (F-15): an authenticated caller with the audit.can-view
	// permission queries the shared audit log (who did what, when, with what
	// outcome and what changed). Events are filtered by actor, action, target,
	// pipeline, and time range.
	mux.HandleFunc("GET /api/audit", s.listAudit)

	// Roles (F-14, RBAC): custom role CRUD (built-in roles cannot be edited or
	// deleted), role bindings (principal + role + optional pipeline scope), and
	// the caller's effective permissions (the UI uses it to disable actions the
	// caller lacks).
	mux.HandleFunc("GET /api/roles", s.listRoles)
	mux.HandleFunc("POST /api/roles", s.createRole)
	mux.HandleFunc("GET /api/roles/{name}", s.getRole)
	mux.HandleFunc("PUT /api/roles/{name}", s.updateRole)
	mux.HandleFunc("DELETE /api/roles/{name}", s.deleteRole)
	mux.HandleFunc("GET /api/role-bindings", s.listBindings)
	mux.HandleFunc("POST /api/role-bindings", s.addBinding)
	mux.HandleFunc("PUT /api/role-bindings/{id}", s.updateBinding)
	mux.HandleFunc("DELETE /api/role-bindings/{id}", s.deleteBinding)
	mux.HandleFunc("GET /api/me/permissions", s.myPermissions)

	// Approval groups (F-27): named sets of users an approval step can
	// reference via `group:<name>`. Viewing requires approvals.can-view;
	// creating/updating/deleting a group and adding/removing members requires
	// approvals.can-manage. The incremental member endpoints back the UI's
	// one-person-at-a-time churn (atomic add/remove in the Database service).
	mux.HandleFunc("GET /api/approval-groups", s.listApprovalGroups)
	mux.HandleFunc("POST /api/approval-groups", s.createApprovalGroup)
	mux.HandleFunc("GET /api/approval-groups/{name}", s.getApprovalGroup)
	mux.HandleFunc("PUT /api/approval-groups/{name}", s.updateApprovalGroup)
	mux.HandleFunc("DELETE /api/approval-groups/{name}", s.deleteApprovalGroup)
	mux.HandleFunc("POST /api/approval-groups/{name}/members", s.addApprovalGroupMember)
	mux.HandleFunc("DELETE /api/approval-groups/{name}/members/{member}", s.removeApprovalGroupMember)

	// Username/password authentication (proxied to the IdP). These are the
	// unauthenticated entry points: login and register require no token, and
	// user/role management requires an authenticated (admin) caller. They are
	// disabled (501) when username/password auth is not enabled.
	mux.HandleFunc("POST /api/login", s.login)
	mux.HandleFunc("POST /api/refresh", s.refresh)
	mux.HandleFunc("POST /api/register", s.register)
	// System info (F-28.4 Slice 4): unauthenticated, strictly non-secret
	// whitelist the UI reads on load to drive show/hide decisions.
	mux.HandleFunc("GET /api/system/info", s.systemInfo)
	mux.HandleFunc("GET /api/users", s.listUsers)
	mux.HandleFunc("POST /api/users", s.createUser)
	mux.HandleFunc("PUT /api/users/{id}", s.updateUser)
	mux.HandleFunc("DELETE /api/users/{id}", s.deleteUser)

	// Groups (F-28.5 Slice 4): READ-ONLY admin surface exposing the enriched
	// group documents (mutation is SCIM-owned). Behind users.can-manage; the
	// IdP is the group directory's home, so an unwired/unreachable IdP
	// degrades to 503.
	mux.HandleFunc("GET /api/groups", s.listGroups)
	mux.HandleFunc("GET /api/groups/{id}", s.getGroup)

	// API keys (F-25, proxied to the IdP). A user with the api-keys.can-manage
	// permission can create a key for themselves or (an admin) for another
	// user, and list their own keys. Listing every key in the system is a
	// separate, more privileged operation (GET /api/api-keys/all) that requires
	// the api-keys.can-list-all permission (granted to admins). The create and
	// rotate responses return the plaintext key exactly once. They are disabled
	// (501) when API-key auth is not enabled.
	mux.HandleFunc("POST /api/api-keys", s.createAPIKey)
	mux.HandleFunc("GET /api/api-keys", s.listAPIKeys)
	mux.HandleFunc("GET /api/api-keys/all", s.listAllAPIKeys)
	mux.HandleFunc("GET /api/api-keys/{id}", s.getAPIKey)
	mux.HandleFunc("PUT /api/api-keys/{id}", s.updateAPIKey)
	mux.HandleFunc("POST /api/api-keys/{id}/rotate", s.rotateAPIKey)
	mux.HandleFunc("DELETE /api/api-keys/{id}", s.deleteAPIKey)
	mux.HandleFunc("POST /api/api-keys/lockout/reset", s.resetAPIKeyLockout)

	// Agent credentials (F-30.2, proxied to the IdP). An admin with
	// agents.can-manage issues/rotates/revokes; agents.can-view lists. The
	// issue and rotate responses return the plaintext JWT exactly once. The
	// renew endpoint is agents.can-manage in Slice 2 (the self-service arm —
	// the agent renewing its OWN credential — lands in Slice 3). Disabled (501)
	// when the IdP is not wired.
	mux.HandleFunc("POST /api/agents/{name}/credentials", s.issueAgentCredential)
	mux.HandleFunc("GET /api/agents/{name}/credentials", s.listAgentCredentials)
	mux.HandleFunc("POST /api/agents/{name}/credentials/{id}/renew", s.renewAgentCredential)
	mux.HandleFunc("POST /api/agents/{name}/credentials/{id}/rotate", s.rotateAgentCredential)
	mux.HandleFunc("DELETE /api/agents/{name}/credentials/{id}", s.revokeAgentCredential)

	// Service accounts (F-26, proxied to the IdP). A principal with the
	// service-accounts.can-* permissions manages service accounts (non-human
	// identities with two API-key slots). The create and rotate responses
	// return the plaintext key(s) exactly once. They are disabled (501) when
	// service-account auth is not enabled.
	mux.HandleFunc("POST /api/service-accounts", s.createServiceAccount)
	mux.HandleFunc("GET /api/service-accounts", s.listServiceAccounts)
	mux.HandleFunc("GET /api/service-accounts/{id}", s.getServiceAccount)
	mux.HandleFunc("PATCH /api/service-accounts/{id}", s.updateServiceAccount)
	mux.HandleFunc("POST /api/service-accounts/{id}/keys/{slot}/rotate", s.rotateServiceAccountKey)
	mux.HandleFunc("POST /api/service-accounts/{id}/disable", s.disableServiceAccount)
	mux.HandleFunc("POST /api/service-accounts/{id}/enable", s.enableServiceAccount)
	mux.HandleFunc("POST /api/service-accounts/{id}/roles", s.assignServiceAccountRoles)
	mux.HandleFunc("DELETE /api/service-accounts/{id}/roles/{role}", s.removeServiceAccountRole)
	mux.HandleFunc("DELETE /api/service-accounts/{id}", s.deleteServiceAccount)
	mux.HandleFunc("POST /api/service-accounts/{id}/lockout/reset", s.resetServiceAccountLockout)

	// SCIM keys (F-28.2, the bounded pool authenticating the corporate SCIM
	// connector). A principal with the scim-keys.can-* permissions manages the
	// pool. The create response returns the plaintext key exactly once. Data
	// plane speaks to the Database service; derivation detours to the IdP (the
	// sole pepper-touching site). Disabled (501) when the pool is not wired.
	mux.HandleFunc("GET /api/scim/keys", s.listScimKeys)
	mux.HandleFunc("POST /api/scim/keys", s.createScimKey)
	mux.HandleFunc("GET /api/scim/keys/{id}", s.getScimKey)
	mux.HandleFunc("PATCH /api/scim/keys/{id}", s.updateScimKey)
	mux.HandleFunc("POST /api/scim/keys/{id}/revoke", s.revokeScimKey)
	mux.HandleFunc("POST /api/scim/keys/{id}/reinstate", s.reinstateScimKey)
	mux.HandleFunc("DELETE /api/scim/keys/{id}", s.deleteScimKey)

	// SCIM mapping groups (F-28.5): named group→role translation sets
	// attached to SCIM keys. Whole-set replace on update; deleting a set
	// detaches its keys.
	mux.HandleFunc("GET /api/scim/mappings", s.listScimMappingGroups)
	mux.HandleFunc("POST /api/scim/mappings", s.createScimMappingGroup)
	mux.HandleFunc("GET /api/scim/mappings/{id}", s.getScimMappingGroup)
	mux.HandleFunc("PATCH /api/scim/mappings/{id}", s.updateScimMappingGroup)
	mux.HandleFunc("DELETE /api/scim/mappings/{id}", s.deleteScimMappingGroup)

	// Live event stream (WebSocket).
	if s.hub != nil {
		mux.HandleFunc("GET /api/ws", s.handleWebSocket)
	}

	return mux
}

// ---------------------------------------------------------------------------
// Pipelines
// ---------------------------------------------------------------------------

type pipelineRequest struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	// Jobs are the pipeline's job definitions (F-08): each carries a key (the
	// job's stable name), needs (dependencies, expressed as the keys of other
	// jobs in the pipeline), a target group, and an execution spec. When
	// present the pipeline's DAG is validated (unique keys, known needs, no
	// cycle) before the pipeline is saved.
	Jobs []pipelineJobRequest `json:"jobs,omitempty"`
	// Triggers are the ways a run of the pipeline can be started other than a
	// manual click (F-09): a cron schedule, a webhook, or an event (another
	// pipeline's run reaching a state). When present they are validated
	// (unique names, kind-specific fields present) before the pipeline is
	// saved.
	Triggers []triggerRequest `json:"triggers,omitempty"`
	// Params are the pipeline's parameter declarations (F-10): the named,
	// typed inputs a run can supply. When present they are validated (unique,
	// non-empty names) before the pipeline is saved.
	Params []parameterRequest `json:"params,omitempty"`
	// Secrets are the pipeline's named secrets (F-12): each carries a name and
	// a plaintext value. The API encrypts each value (with the configured key)
	// before persisting it; the plaintext is never stored or returned. When
	// present they are validated (unique, non-empty names) before the pipeline
	// is saved.
	Secrets []secretRequest `json:"secrets,omitempty"`
	// FailureMode is the pipeline's default failure mode (F-01): "all" (default),
	// "best_effort", or "any"; a job that sets its own failure mode overrides
	// this, and a job that sets none inherits it.
	FailureMode string `json:"failureMode,omitempty"`
	// Approvers is the pipeline's DEFAULT approver references (F-27): each is
	// `group:<name>`, `role:<name>`, or a bare user identifier. An approval
	// step that sets no `approvers` param of its own inherits this set (merged
	// into the step's params at save time, so it bakes into the per-run spec
	// snapshot, F-11). A step that sets its own `approvers` wholly overrides
	// it.
	Approvers []string `json:"approvers,omitempty"`
	// Quorum is the pipeline's DEFAULT quorum depth K (F-27): the number of
	// DISTINCT authorized approvers whose approvals resolve a gate. An
	// approval step that sets no `quorum` param of its own inherits this value
	// (merged at save time). A step that sets its own `quorum` wholly
	// overrides it. Zero means no default (a single approval resolves).
	Quorum int `json:"quorum,omitempty"`
	// ConcurrencyKeys are the pipeline's concurrency keys (F-16): named, global
	// locks that serialize a run of this pipeline against runs of any other
	// pipeline that shares a key. A job's effective key set is the union of the
	// pipeline's keys and the job's own keys.
	ConcurrencyKeys []string `json:"concurrencyKeys,omitempty"`
	// Labels are the pipeline's labels (F-29): a set of key/value pairs that label
	// the pipeline. They are combined with the labels of a run's other resources
	// (job, environment, agent group, agent) onto the run's job instances.
	Labels map[string]string `json:"labels,omitempty"`
	// Annotations are the pipeline's free-form key/value pairs (F-21.7,
	// metadata.annotations): used only for UI searchability — they never
	// affect behavior.
	Annotations map[string]string `json:"annotations,omitempty"`
	// VariableSets are the pipeline's named variable sets (F-21.1.3). They are
	// populated only by the file-format import path (decodePipelineRequest); a
	// JSON body carries no variable sets.
	VariableSets []*dbpb.VariableSet `json:"-"`
	// SecretSources are the pipeline's named secret sources (F-21.1.3 / F-12).
	// They are populated only by the file-format import path (decodePipelineRequest);
	// a JSON body carries no secret sources.
	SecretSources []*dbpb.SecretSource `json:"-"`
	// Artifacts are the pipeline's named package references (F-21.6,
	// spec.artifacts). They are populated only by the file-format import path
	// (decodePipelineRequest); a JSON body carries no package references.
	Artifacts []*dbpb.PackageArtifact `json:"-"`
	// HasArtifacts reports whether the REQUEST mentions the pipeline's
	// package references at all (F-21.6): a file-format import that carries a
	// spec.artifacts key (even an empty one — clearing the references) sets
	// it, so the update path knows to REPLACE the stored references rather
	// than leave them untouched. A JSON-schema body never sets it.
	HasArtifacts bool `json:"-"`
	// PeriodicRefresh is the pipeline's file-declared periodic-refresh policy
	// (F-21.5.1, spec.periodicRefresh): the steady-state cadence (a duration)
	// and/or the cron expression, plus the per-pipeline admin gate. It is
	// carried by BOTH the file-format import path (populated by the compiler)
	// and the JSON schema form (a nested "periodicRefresh" object). Nil means
	// the body does not mention the policy — the database service leaves the
	// stored policy and gate untouched.
	PeriodicRefresh *periodicRefreshRequest `json:"periodicRefresh,omitempty"`
}

// periodicRefreshRequest is the request form of a pipeline's file-declared
// periodic-refresh policy (F-21.5.1, spec.periodicRefresh). Interval is a
// duration string (e.g. "2m"); Schedule is a cron expression (precise timing
// — e.g. after-hours syncs when load is minimal); when both are set the cron
// drives. OverridesAllowed, when present, sets the per-pipeline admin gate
// (whether the file's cadence is honored); absent means the default (allowed).
type periodicRefreshRequest struct {
	Interval         string `json:"interval,omitempty"`
	Schedule         string `json:"schedule,omitempty"`
	OverridesAllowed *bool  `json:"overridesAllowed,omitempty"`
}

// decodePipelineRequest reads a pipeline request body, which is either a
// definition in the file format (F-21.1: a YAML or JSON document with an
// apiVersion, kind, metadata, and spec) or the JSON schema form. A body that
// parses as a file-format document is run through the compiler (validate + map
// to the schema); otherwise it is decoded as the JSON schema form. This is what
// makes a YAML definition runnable via the API (F-21.1.4 import).
//
// pipelineID identifies the pipeline being created or updated (0 for a create,
// where no source is attached yet). When the pipeline has an attached source
// (F-21.5.1), its reference is the root against which the file's relative
// import locators are resolved (F-21.4); a freshly created pipeline has no
// source, so only full references are resolvable in its file.
func (s *Server) decodePipelineRequest(r *http.Request, pipelineID int64) (*pipelineRequest, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}
	if len(body) == 0 {
		return nil, fmt.Errorf("empty body")
	}
	// The file format is detected by a top-level "apiVersion" key (the JSON
	// schema form has no such key). A body that is not valid YAML/JSON at all
	// is reported as an invalid body.
	if isPipelineFileFormat(body) {
		req, variableSets, secretSources, cerr := s.compilePipelineFile(r.Context(), "", body, s.importRootReference(r.Context(), pipelineID))
		if cerr != nil {
			return nil, cerr
		}
		req.VariableSets = variableSets
		req.SecretSources = secretSources
		// The file-format funnel (requestFromFile) already merged the pipeline's
		// DEFAULT approval-gate settings (F-27) into the approval steps.
		return req, nil
	}
	var req pipelineRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, fmt.Errorf("invalid body: %w", err)
	}
	// Merge the pipeline's DEFAULT approval-gate settings (F-27) into every
	// approval step that does not set its own, at SAVE time — so the merged
	// params bake into the per-run spec snapshot (F-11).
	applyApprovalDefaults(&req)
	return &req, nil
}

// importRootReference returns the pipeline's source reference (parsed) as the
// root for resolving the file's relative import locators (F-21.4). It is nil
// when the pipeline has no attached source (freshly created) or the source
// cannot be read, in which case only full references are resolvable.
func (s *Server) importRootReference(ctx context.Context, pipelineID int64) *sourceref.Reference {
	if pipelineID <= 0 || s.clients.Database == nil {
		return nil
	}
	src, err := s.clients.Database.GetPipelineSource(ctx, &dbpb.GetPipelineSourceRequest{PipelineId: pipelineID})
	if err != nil {
		return nil
	}
	ref, err := sourceref.ParseReference(src.GetReference())
	if err != nil {
		return nil
	}
	return ref
}

// isPipelineFileFormat reports whether body is a definition in the file format
// (F-21.1): a mapping that carries a top-level "apiVersion" key. The JSON
// schema form (a pipelineRequest) has no such key, so its presence is the
// discriminator between the two body forms.
func isPipelineFileFormat(body []byte) bool {
	var root map[string]yaml.Node
	if err := yaml.Unmarshal(body, &root); err != nil {
		return false
	}
	_, ok := root["apiVersion"]
	return ok
}

// parameterRequest is the JSON form of a single pipeline parameter (F-10): a
// name, an optional default value, and an optional description. A run
// supplies concrete values for the pipeline's parameters; a parameter not
// supplied falls back to its default.
type parameterRequest struct {
	Name        string `json:"name"`
	Default     string `json:"default,omitempty"`
	Description string `json:"description,omitempty"`
}

// secretRequest is the JSON form of a single pipeline secret (F-12): a name
// and a plaintext value. The API encrypts the value before persisting it; the
// plaintext is never stored or returned to the UI.
type secretRequest struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// triggerRequest is the JSON form of a single pipeline trigger (F-09). Type
// selects the trigger kind ("cron", "webhook", or "event") and the remaining
// fields carry the kind-specific settings: Cron for a cron trigger, Secret and
// OIDCIssuer/OIDCClaims for a webhook trigger, and EventPipeline/EventStatus
// for an event trigger.
type triggerRequest struct {
	Name          string            `json:"name"`
	Type          string            `json:"type"`
	Cron          string            `json:"cron,omitempty"`
	Secret        string            `json:"secret,omitempty"`
	EventPipeline string            `json:"event_pipeline,omitempty"`
	EventStatus   string            `json:"event_status,omitempty"`
	Params        map[string]string `json:"params,omitempty"`
	// OIDCIssuer is the OIDC issuer of the token a webhook caller must
	// present (a webhook trigger); when set the API verifies the caller's
	// Bearer token against it and matches its claims against OIDCClaims.
	OIDCIssuer string `json:"oidc_issuer,omitempty"`
	// OIDCClaims are the claims a webhook caller's OIDC token must carry for
	// the trigger to match (a webhook trigger); a value of "*" is a wildcard.
	OIDCClaims map[string]string `json:"oidc_claims,omitempty"`
}

// pipelineJobRequest is the JSON form of a single job definition in a
// pipeline (F-08). Key is the job's stable, pipeline-scoped identifier; Needs
// lists the keys of the jobs this job depends on; Spec is the execution spec
// to snapshot onto each of the job's run instances.
type pipelineJobRequest struct {
	Key         string          `json:"key"`
	Name        string          `json:"name,omitempty"`
	TargetGroup string          `json:"target_group,omitempty"`
	Needs       []string        `json:"needs,omitempty"`
	Spec        *jobSpecRequest `json:"spec,omitempty"`
	// AgentGroup is the agent group the job runs on (F-17); empty means the
	// job runs on an ephemeral Kubernetes agent (or, for a file-imported job,
	// the pipeline's spec.agentGroup). It is carried to the database service
	// as the job's target group.
	AgentGroup string `json:"agentGroup,omitempty"`
	// Environment is the environment the job targets (F-17); empty means the
	// job targets its raw agent group.
	Environment string `json:"environment,omitempty"`
	// Automation is the job's own automation setting (F-17): "automatic" or
	// "manual"; empty means the job defers to its environment's policy.
	Automation string `json:"automation,omitempty"`
	// Approval is the job's override of its environment's approval policy
	// (F-17): "none" or "required"; empty means the job defers to the
	// environment's flag.
	Approval string `json:"approval,omitempty"`
	// Variables are the job's effective variables (F-21.1.3): the union of the
	// job's inline variables and the variables of the variable sets it
	// references (merged at import time, the job's inline variables winning on
	// a key collision). They are denormalized onto each job instance at run
	// creation.
	Variables []*dbpb.Variable `json:"variables,omitempty"`
	// VaultImports are the job's every-key vault imports (F-21.4): the union of
	// the referenced sets' vault imports. They are denormalized onto each job
	// instance at run creation and expanded at dispatch (the API fetches each
	// vault and creates one variable per key). Populated only by the
	// file-format import path (decodePipelineRequest); a JSON body carries no
	// vault imports.
	VaultImports []*dbpb.VaultImport `json:"-"`
	// Labels are the job's labels (F-29): a set of key/value pairs that label the
	// job. They are combined with the labels of the run's other resources
	// (pipeline, environment, agent group, agent) onto the run's job
	// instances.
	Labels map[string]string `json:"labels,omitempty"`
}

func (s *Server) createPipeline(w http.ResponseWriter, r *http.Request) {
	if !s.requirePermission(w, r, authz.PermPipelinesCreate, authz.Resource{}) {
		return
	}
	// A newly created pipeline has no attached source yet, so the file's
	// relative import locators resolve against no root (only full references
	// are usable until a source is attached, F-21.4 / F-21.5.1).
	req, err := s.decodePipelineRequest(r, 0)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	jobs, err := pipelineJobsToProto(req.Jobs)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid jobs: %v", err)
		return
	}
	secrets, err := s.pipelineSecretsToProto(r.Context(), req.Secrets)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid secrets: %v", err)
		return
	}
	policy := periodicRefreshPolicy(req)
	pipeline, err := s.clients.Database.CreatePipeline(r.Context(), &dbpb.CreatePipelineRequest{
		Name:            req.Name,
		Description:     req.Description,
		FailureMode:     failureModeFromName(req.FailureMode),
		Jobs:            jobs,
		Triggers:        triggersToProto(req.Triggers),
		Params:          pipelineParamsToProto(req.Params),
		Secrets:         secrets,
		ConcurrencyKeys: req.ConcurrencyKeys,
		Labels:          req.Labels,
		Annotations:     req.Annotations,
		VariableSets:    req.VariableSets,
		SecretSources:   req.SecretSources,
		// The pipeline's named package references (F-21.6, spec.artifacts); a
		// create always carries them (possibly empty — no references).
		Artifacts: req.Artifacts,
		// A create always carries the policy (possibly empty — no policy) and
		// the stated gate value (defaulting to allowed).
		PeriodicRefreshInterval:         policy.interval,
		PeriodicRefreshSchedule:         policy.schedule,
		PeriodicRefreshOverridesAllowed: policy.allowed,
	})
	if err != nil {
		grpcError(w, err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionPipelineCreate,
		TargetKind: audit.TargetPipeline,
		TargetID:   strconv.FormatInt(pipeline.GetId(), 10),
		TargetName: pipeline.GetName(),
		PipelineID: pipeline.GetId(),
		Outcome:    audit.OutcomeSuccess,
		NewValue:   auditPipelineValue(pipeline),
	})
	writeJSON(w, http.StatusCreated, pipeline)
}

// getPipeline returns a single pipeline's compiled definition (F-21.5.1):
// the same shape the UI editor shows, so the UI and the file are two views of
// the same model. It requires pipelines.can-view.
func (s *Server) getPipeline(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermPipelinesView, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	pipeline, err := s.clients.Database.GetPipeline(r.Context(), &dbpb.GetPipelineRequest{Id: pipelineID})
	if err != nil {
		// A soft-deleted pipeline is invisible to GetPipeline: surface it as
		// a deleted tombstone (with its name) so the UI can show the
		// post-delete page with an Undelete button instead of a bare 404.
		if status.Code(err) == codes.NotFound {
			if deleted, derr := s.clients.Database.GetDeletedPipeline(r.Context(), &dbpb.GetDeletedPipelineRequest{Id: pipelineID}); derr == nil {
				writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": deleted.GetId(), "name": deleted.GetName()})
				return
			}
		}
		grpcError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, pipeline)
}

// deletePipeline soft-deletes a pipeline (pipelines.can-delete): it
// disappears from the list and starts no new runs, but its definitions,
// runs, and version history stay intact for a restore.
func (s *Server) deletePipeline(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermPipelinesDelete, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	oldPipeline, _ := s.clients.Database.GetPipeline(r.Context(), &dbpb.GetPipelineRequest{Id: pipelineID})
	if _, err := s.clients.Database.DeletePipeline(r.Context(), &dbpb.DeletePipelineRequest{Id: pipelineID}); err != nil {
		grpcError(w, err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionPipelineDelete,
		TargetKind: audit.TargetPipeline,
		TargetID:   strconv.FormatInt(pipelineID, 10),
		TargetName: oldPipeline.GetName(),
		PipelineID: pipelineID,
		Outcome:    audit.OutcomeSuccess,
		OldValue:   auditPipelineValue(oldPipeline),
	})
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": pipelineID, "name": oldPipeline.GetName()})
}

// restorePipeline clears a soft-deleted pipeline's tombstone, making it
// visible and runnable again exactly as it was.
func (s *Server) restorePipeline(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermPipelinesDelete, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	pipeline, err := s.clients.Database.RestorePipeline(r.Context(), &dbpb.RestorePipelineRequest{Id: pipelineID})
	if err != nil {
		grpcError(w, err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionPipelineRestore,
		TargetKind: audit.TargetPipeline,
		TargetID:   strconv.FormatInt(pipelineID, 10),
		TargetName: pipeline.GetName(),
		PipelineID: pipelineID,
		Outcome:    audit.OutcomeSuccess,
		NewValue:   auditPipelineValue(pipeline),
	})
	writeJSON(w, http.StatusOK, pipeline)
}

func (s *Server) updatePipeline(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermPipelinesEdit, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	// The pipeline's attached source (if any) is the root the file's relative
	// import locators resolve against (F-21.4 / F-21.5.1).
	req, err := s.decodePipelineRequest(r, pipelineID)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	jobs, err := pipelineJobsToProto(req.Jobs)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid jobs: %v", err)
		return
	}
	secrets, err := s.pipelineSecretsToProto(r.Context(), req.Secrets)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid secrets: %v", err)
		return
	}
	// Fetch the pipeline's current state so the audit event can record what
	// changed (old value vs new value, F-15). A failure to fetch it (the
	// pipeline was deleted concurrently) does not block the update.
	oldPipeline, _ := s.clients.Database.GetPipeline(r.Context(), &dbpb.GetPipelineRequest{Id: pipelineID})
	policy := periodicRefreshPolicy(req)
	pipeline, err := s.clients.Database.UpdatePipeline(r.Context(), &dbpb.UpdatePipelineRequest{
		Id:              pipelineID,
		Name:            req.Name,
		Description:     req.Description,
		HasDescription:  true,
		FailureMode:     failureModeFromName(req.FailureMode),
		Jobs:            jobs,
		Triggers:        triggersToProto(req.Triggers),
		Params:          pipelineParamsToProto(req.Params),
		Secrets:         secrets,
		ConcurrencyKeys: req.ConcurrencyKeys,
		Labels:          req.Labels,
		HasLabels:       true,
		// The disabled flag is NOT a definition facet: a full PUT preserves
		// the stored value (the PATCH door owns it), so a definition edit
		// never silently re-enables a disabled pipeline.
		Disabled:      oldPipeline.GetDisabled(),
		HasDisabled:   true,
		Annotations:   req.Annotations,
		VariableSets:  req.VariableSets,
		SecretSources: req.SecretSources,
		// The pipeline's named package references (F-21.6): replaced only
		// when the request MENTIONED them (the file-format import path sets
		// HasArtifacts from the presence of the spec.artifacts key — an
		// empty/null key clears them; a JSON-schema body never mentions them
		// and leaves the stored references untouched).
		Artifacts:                       req.Artifacts,
		HasArtifacts:                    req.HasArtifacts,
		PeriodicRefreshInterval:         policy.interval,
		PeriodicRefreshSchedule:         policy.schedule,
		HasPeriodicRefresh:              policy.present,
		PeriodicRefreshOverridesAllowed: policy.allowed,
	})
	if err != nil {
		grpcError(w, err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionPipelineUpdate,
		TargetKind: audit.TargetPipeline,
		TargetID:   strconv.FormatInt(pipeline.GetId(), 10),
		TargetName: pipeline.GetName(),
		PipelineID: pipeline.GetId(),
		Outcome:    audit.OutcomeSuccess,
		OldValue:   auditPipelineValue(oldPipeline),
		NewValue:   auditPipelineValue(pipeline),
	})
	writeJSON(w, http.StatusOK, pipeline)
}

// patchPipelineRequest is the body of PATCH /api/pipelines/{id}: the
// LIGHTWEIGHT door for the pipeline's cosmetic facets — name, description,
// labels (F-29), and the disabled flag. Carrying ONLY those avoids the full
// definition body a PUT demands — a cosmetic relabel should not churn the
// pipeline's version history (every PUT snapshots a new version, F-11). All
// fields are optional, but at least one must be present; a present
// description (even an empty one, which clears it) is distinguished from an
// absent one by pointer presence, a present labels map (even an empty one,
// which clears the set) by nil-ness, and a present disabled flag by pointer
// presence (an explicit false re-enables).
type patchPipelineRequest struct {
	Name        *string           `json:"name,omitempty"`
	Description *string           `json:"description,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
	Disabled    *bool             `json:"disabled,omitempty"`
}

// patchPipeline edits a pipeline's name and/or description (the lightweight
// counterpart of updatePipeline): the body carries ONLY those facets, and
// the Database service's sparse-update semantics apply them without touching
// the definition, triggers, params, or any other facet. Audited distinctly
// (pipeline.rename) so a cosmetic relabel is separable from a substantive
// update in the audit log.
func (s *Server) patchPipeline(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermPipelinesEdit, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	var req patchPipelineRequest
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			httpError(w, http.StatusBadRequest, "invalid body: %v", err)
			return
		}
	}
	if req.Name == nil && req.Description == nil && req.Labels == nil && req.Disabled == nil {
		httpError(w, http.StatusBadRequest, "name, description, labels, or disabled is required")
		return
	}
	update := &dbpb.UpdatePipelineRequest{Id: pipelineID}
	if req.Name != nil {
		name := strings.TrimSpace(*req.Name)
		if name == "" {
			httpError(w, http.StatusBadRequest, "name is required")
			return
		}
		update.Name = name
	}
	if req.Description != nil {
		update.Description = strings.TrimSpace(*req.Description)
		update.HasDescription = true
	}
	if req.Labels != nil {
		// A present labels map REPLACES the pipeline's set (an empty map
		// clears it); keys are trimmed and must be non-empty, values are
		// trimmed (an empty value is legitimate). has_labels carries the
		// presence (proto3 maps lose it over the wire), so a
		// name/description-only PATCH leaves the labels untouched.
		labels := make(map[string]string, len(req.Labels))
		for key, value := range req.Labels {
			key = strings.TrimSpace(key)
			if key == "" {
				httpError(w, http.StatusBadRequest, "label keys must be non-empty")
				return
			}
			labels[key] = strings.TrimSpace(value)
		}
		update.Labels = labels
		update.HasLabels = true
	}
	if req.Disabled != nil {
		update.Disabled = *req.Disabled
		update.HasDisabled = true
	}
	// Fetch the current state first so the audit records old vs new (a
	// concurrent deletion surfacing as an error below is fine).
	oldPipeline, _ := s.clients.Database.GetPipeline(r.Context(), &dbpb.GetPipelineRequest{Id: pipelineID})
	pipeline, err := s.clients.Database.UpdatePipeline(r.Context(), update)
	if err != nil {
		grpcError(w, err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionPipelineRename,
		TargetKind: audit.TargetPipeline,
		TargetID:   strconv.FormatInt(pipeline.GetId(), 10),
		TargetName: pipeline.GetName(),
		PipelineID: pipeline.GetId(),
		Outcome:    audit.OutcomeSuccess,
		OldValue:   auditPipelineValue(oldPipeline),
		NewValue:   auditPipelineValue(pipeline),
	})
	// No live-event publication: like updatePipeline, a rename relies on the
	// callers' own re-fetch (the UI re-fetches after a successful PATCH).
	writeJSON(w, http.StatusOK, pipeline)
}

// periodicRefreshPolicy extracts the file-declared periodic-refresh policy
// (F-21.5.1) from a pipeline request: present reports whether the body
// mentioned the policy at all (driving the update's has_periodic_refresh),
// interval/schedule carry the values, and allowed is the stated gate (an
// absent gate defaults to allowed).
func periodicRefreshPolicy(req *pipelineRequest) (policy struct {
	present  bool
	interval string
	schedule string
	allowed  bool
}) {
	// Absent ⇒ the default stance: ALLOWED. A body that does not mention the
	// policy neither denies nor grants anything special — the gate stays at
	// its safe default (true), so the view never misleadingly reports a
	// denial on a plain pipeline.
	policy.allowed = true
	if req.PeriodicRefresh == nil {
		return policy
	}
	pr := req.PeriodicRefresh
	policy.present = true
	policy.interval = pr.Interval
	policy.schedule = pr.Schedule
	policy.allowed = pr.OverridesAllowed == nil || *pr.OverridesAllowed
	return policy
}

// triggersToProto converts the JSON trigger definitions into the proto Trigger
// list carried to the database service (F-09). It returns nil when there are
// no triggers, so an update with no triggers leaves the pipeline's triggers
// unchanged.
func triggersToProto(triggers []triggerRequest) []*dbpb.Trigger {
	if len(triggers) == 0 {
		return nil
	}
	out := make([]*dbpb.Trigger, 0, len(triggers))
	for _, trigger := range triggers {
		out = append(out, &dbpb.Trigger{
			Name:          trigger.Name,
			Type:          triggerTypeFromName(trigger.Type),
			Cron:          trigger.Cron,
			Secret:        trigger.Secret,
			EventPipeline: trigger.EventPipeline,
			EventStatus:   runStatusFromName(trigger.EventStatus),
			Params:        trigger.Params,
			OidcIssuer:    trigger.OIDCIssuer,
			OidcClaims:    trigger.OIDCClaims,
		})
	}
	return out
}

// pipelineParamsToProto converts the JSON parameter declarations into the
// proto Parameter list carried to the database service (F-10). It returns nil
// when there are no params, so an update with no params leaves the pipeline's
// parameters unchanged.
func pipelineParamsToProto(params []parameterRequest) []*dbpb.Parameter {
	if len(params) == 0 {
		return nil
	}
	out := make([]*dbpb.Parameter, 0, len(params))
	for _, param := range params {
		out = append(out, &dbpb.Parameter{
			Name:        param.Name,
			Default:     param.Default,
			Description: param.Description,
		})
	}
	return out
}

// pipelineSecretsToProto converts the JSON secret declarations into the proto
// Secret list carried to the database service (F-12). Each plaintext value is
// encrypted with the API's secret store before it is handed off, so the
// database service only ever sees ciphertext. It returns nil when there are no
// secrets, so an update with no secrets leaves the pipeline's secrets
// unchanged. It is an error to supply secrets when no store is available (the
// API cannot encrypt them).
func (s *Server) pipelineSecretsToProto(ctx context.Context, reqs []secretRequest) ([]*dbpb.Secret, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	if s.secretStore == nil {
		return nil, fmt.Errorf("secrets are not supported: no secret store is available")
	}
	seen := make(map[string]struct{}, len(reqs))
	out := make([]*dbpb.Secret, 0, len(reqs))
	for _, req := range reqs {
		if req.Name == "" {
			return nil, fmt.Errorf("secret has an empty name")
		}
		if _, dup := seen[req.Name]; dup {
			return nil, fmt.Errorf("duplicate secret name %q", req.Name)
		}
		seen[req.Name] = struct{}{}
		encrypted, err := s.secretStore.Encrypt(ctx, req.Value)
		if err != nil {
			return nil, fmt.Errorf("encrypt secret %q: %w", req.Name, err)
		}
		out = append(out, &dbpb.Secret{Name: req.Name, Encrypted: encrypted})
	}
	return out, nil
}

// triggerTypeFromName maps a trigger's JSON type to the proto TriggerType
// (F-09).
func triggerTypeFromName(name string) dbpb.TriggerType {
	switch name {
	case "cron":
		return dbpb.TriggerType_TRIGGER_TYPE_CRON
	case "webhook":
		return dbpb.TriggerType_TRIGGER_TYPE_WEBHOOK
	case "event":
		return dbpb.TriggerType_TRIGGER_TYPE_EVENT
	default:
		return dbpb.TriggerType_TRIGGER_TYPE_UNSPECIFIED
	}
}

// runStatusFromName maps a run status name to the proto RunStatus (F-09).
func runStatusFromName(name string) dbpb.RunStatus {
	switch name {
	case "pending":
		return dbpb.RunStatus_RUN_STATUS_PENDING
	case "running":
		return dbpb.RunStatus_RUN_STATUS_RUNNING
	case "succeeded":
		return dbpb.RunStatus_RUN_STATUS_SUCCEEDED
	case "failed":
		return dbpb.RunStatus_RUN_STATUS_FAILED
	case "cancelled":
		return dbpb.RunStatus_RUN_STATUS_CANCELLED
	case "waiting_gate":
		return dbpb.RunStatus_RUN_STATUS_WAITING_GATE
	default:
		return dbpb.RunStatus_RUN_STATUS_UNSPECIFIED
	}
}

// applyApprovalDefaults merges the pipeline's DEFAULT approver references and
// quorum depth (F-27) into every approval step that does not set its own. It
// runs at SAVE time (both the file-format and JSON-schema birthplaces of a
// pipelineRequest), so the merged params bake into the per-run spec snapshot
// (F-11): a run's gates reflect the defaults in force when the run started.
// Override is WHOLESALE per param: a step that sets `approvers` ignores the
// pipeline default (likewise `quorum`), so a step may set one and inherit the
// other. A step that is not an approval step (type "approval") is untouched.
func applyApprovalDefaults(req *pipelineRequest) {
	if len(req.Approvers) == 0 && req.Quorum == 0 {
		return
	}
	for ji := range req.Jobs {
		spec := req.Jobs[ji].Spec
		if spec == nil {
			continue
		}
		for si := range spec.Steps {
			step := &spec.Steps[si]
			if step.Type != stepTypeApproval {
				continue
			}
			if step.Params == nil {
				step.Params = map[string]*paramValueRequest{}
			}
			if len(req.Approvers) > 0 {
				if _, ok := step.Params[paramKeyApprovers]; !ok {
					step.Params[paramKeyApprovers] = &paramValueRequest{Strings: req.Approvers}
				}
			}
			if req.Quorum > 0 {
				if _, ok := step.Params[paramKeyQuorum]; !ok {
					step.Params[paramKeyQuorum] = &paramValueRequest{String: strconv.Itoa(req.Quorum)}
				}
			}
		}
	}
}

// pipelineJobsToProto converts the JSON job definitions into the proto
// JobDefinition list carried to the database service (F-08). It returns nil
// when there are no jobs, so an update with no jobs leaves the pipeline's
// definitions unchanged.
func pipelineJobsToProto(jobs []pipelineJobRequest) ([]*dbpb.JobDefinition, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	defs := make([]*dbpb.JobDefinition, 0, len(jobs))
	for _, job := range jobs {
		spec, err := job.Spec.toProtoSpec()
		if err != nil {
			return nil, fmt.Errorf("job %q: %w", job.Key, err)
		}
		// The job's agent group (F-17): the file's agentGroup (defaulting to
		// the pipeline's spec.agentGroup) takes precedence over the JSON
		// target_group; a job with neither runs on an ephemeral worker.
		targetGroup := job.TargetGroup
		if job.AgentGroup != "" {
			targetGroup = job.AgentGroup
		}
		defs = append(defs, &dbpb.JobDefinition{
			Key:          job.Key,
			Name:         job.Name,
			TargetGroup:  targetGroup,
			Needs:        job.Needs,
			Spec:         spec,
			Labels:       job.Labels,
			Environment:  job.Environment,
			Automation:   automationFromName(job.Automation),
			Approval:     approvalPolicyFromName(job.Approval),
			Variables:    job.Variables,
			VaultImports: job.VaultImports,
		})
	}
	return defs, nil
}

// failureModeFromName maps a failure-mode name ("all", "best_effort", "any", or
// "") onto the proto enum. An unrecognized or empty name maps to
// FAILURE_MODE_UNSPECIFIED (inherit the pipeline's default).
func failureModeFromName(name string) dbpb.FailureMode {
	switch name {
	case "all":
		return dbpb.FailureMode_FAILURE_MODE_ALL
	case "best_effort":
		return dbpb.FailureMode_FAILURE_MODE_BEST_EFFORT
	case "any":
		return dbpb.FailureMode_FAILURE_MODE_ANY
	default:
		return dbpb.FailureMode_FAILURE_MODE_UNSPECIFIED
	}
}

// approvalPolicyFromName maps an approval-policy name ("none", "required", or
// "") onto the proto enum. An unrecognized or empty name maps to
// APPROVAL_POLICY_UNSPECIFIED (defer to the environment's flag).
func approvalPolicyFromName(name string) dbpb.ApprovalPolicy {
	switch name {
	case "none":
		return dbpb.ApprovalPolicy_APPROVAL_POLICY_NONE
	case "required":
		return dbpb.ApprovalPolicy_APPROVAL_POLICY_REQUIRED
	default:
		return dbpb.ApprovalPolicy_APPROVAL_POLICY_UNSPECIFIED
	}
}

func (s *Server) listPipelines(w http.ResponseWriter, r *http.Request) {
	// Filter by the caller's visible pipelines (F-14) instead of gating on
	// Resource{}: a pipeline-scoped user sees only their own pipelines
	// (possibly none), not a blanket denial.
	visible, err := s.visiblePipelineIDs(r.Context(), r)
	if err != nil {
		httpError(w, http.StatusInternalServerError, "authorization: %v", err)
		return
	}
	// A label filter (F-29) is given as repeated label=key=value query params
	// (e.g. ?label=team=backend&label=cost=1234); a pipeline is returned only
	// when it carries every one of the given labels.
	labels, err := labelFilterFromQuery(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid label filter: %v", err)
		return
	}
	if visible != nil && len(visible) == 0 {
		writeJSON(w, http.StatusOK, []any{})
		return
	}
	response, err := s.clients.Database.ListPipelines(r.Context(), &dbpb.ListPipelinesRequest{Labels: labels, PipelineIds: visible, Restricted: visible != nil})
	if err != nil {
		grpcError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, nonNil(response.GetPipelines()))
}

// ---------------------------------------------------------------------------
// Pipeline runs (F-07)
// ---------------------------------------------------------------------------

// runRequest is the body of POST /api/pipelines/{id}/runs. Trigger is how the
// run was started (e.g. "manual"); Params are the run's parameters (F-10);
// PipelineVersion, when set (> 0), is the specific version of the pipeline to
// execute (F-11) — a re-run of an old run against its original version. When
// 0 the run executes the pipeline's current version. ReleaseName is the run's
// REQUIRED free-form human label (the "release name"): the handler TRIMS it
// and rejects a blank with 400 — a release is never anonymous, and the API no
// longer inherits the previous run's name (each release names ITSELF; the
// Database service's inheritance primitive remains for INTERNAL callers such
// as restarts).
type runRequest struct {
	Trigger         string            `json:"trigger,omitempty"`
	Params          map[string]string `json:"params,omitempty"`
	PipelineVersion int32             `json:"pipeline_version,omitempty"`
	ReleaseName     string            `json:"release_name,omitempty"`
}

// createRun triggers a new execution of a pipeline (F-07): it asks the
// scheduler to create a PipelineRun and one job instance per job definition in
// the pipeline, then drive them. The run's overall status is derived from its
// job instances by the scheduler's run-status loop. When the request names a
// specific version (F-11) the run executes that version's definition and
// records it; otherwise it executes the pipeline's current version.
func (s *Server) createRun(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermRunsTrigger, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	var req runRequest
	// An empty body is allowed (a run with the default trigger and no params);
	// json.Decoder reports io.EOF for one, which we treat as "no body".
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	// Refresh-on-run (F-21.5.3): for an externally-sourced pipeline, sync the
	// source FIRST so the run executes the latest reviewed definition —
	// "what I just kicked off is what is in the source right now". A failure
	// does NOT block the run (it proceeds on the last good definition; the
	// error is recorded on the source state). No-op for UI-authored
	// pipelines.
	s.refreshOnRun(r.Context(), pipelineID)
	// The release name is REQUIRED (UI and backend agree): trim it and refuse
	// a blank with 400. Previously an omitted name fell through to the
	// database service's inheritance (the run adopted the most recent named
	// run's label); releases now name THEMSELVES — no silent carry-over.
	releaseName := strings.TrimSpace(req.ReleaseName)
	if releaseName == "" {
		httpError(w, http.StatusBadRequest, "release_name is required")
		return
	}
	run, err := s.clients.Scheduler.CreateRun(r.Context(), &schedpb.CreateRunRequest{
		PipelineId:      pipelineID,
		Trigger:         req.Trigger,
		Params:          req.Params,
		PipelineVersion: req.PipelineVersion,
		ReleaseName:     releaseName,
	})
	if err != nil {
		grpcError(w, err)
		return
	}
	trigger := req.Trigger
	if trigger == "" {
		trigger = "manual"
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionRunTrigger,
		TargetKind: audit.TargetRun,
		TargetID:   strconv.FormatInt(run.GetId(), 10),
		PipelineID: pipelineID,
		RunID:      run.GetId(),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"trigger": trigger, "params": req.Params, "pipeline_version": req.PipelineVersion, "release_name": req.ReleaseName}),
	})
	s.publish(Event{Type: EventRunStatus, RunID: run.GetId(), Status: runStatusName(run.GetStatus())})
	writeJSON(w, http.StatusCreated, run)
}

// restartRequest is the body of POST /api/pipelines/{id}/restart (F-22):
// FromJob is the CUT POINT, named by the anchor run's stable job key (F-08) —
// this job and everything downstream of it re-execute fresh; its strict
// ancestors are carried over as terminal clones.
type restartRequest struct {
	FromJob string `json:"from_job"`
}

// restartPipeline is the MANUAL door into restoration (F-22): it spawns a
// resumption of the pipeline's latest successful, non-rollback-origin run
// (the ANCHOR) from the requested cut point. Unlike the armed door (a
// rollback step handler's API mediation), the manual door BYPASSES the no-
// re-arm and cooldown guards — an operator may legitimately cascade a
// rollback (rewinding a rollback's own anchor) and may override a flapping
// pipeline; every initiation is audited with the operator's identity. It
// retains the anchor-existence and cut-point validations (both surface as
// clear errors).
func (s *Server) restartPipeline(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermRunsRestore, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	var req restartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	if req.FromJob == "" {
		httpError(w, http.StatusBadRequest, "from_job is required")
		return
	}
	// The anchor: the latest successful, NON-ROLLBACK-ORIGIN run of the
	// pipeline (Database.PreviousSuccessfulRun). NotFound → nothing to restore
	// to (e.g. the first-ever deploy).
	anchor, err := s.clients.Database.PreviousSuccessfulRun(r.Context(), &dbpb.PreviousSuccessfulRunRequest{PipelineId: pipelineID})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			httpError(w, http.StatusConflict, "no successful run to restore to")
			return
		}
		grpcError(w, err)
		return
	}
	spawned, err := s.clients.Scheduler.RestartRun(r.Context(), &schedpb.RestartRunRequest{
		AnchorRunId: anchor.GetId(),
		FromJobKey:  req.FromJob,
	})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			httpError(w, http.StatusBadRequest, "cut point %q not found among the jobs of run #%d", req.FromJob, anchor.GetId())
			return
		}
		grpcError(w, err)
		return
	}
	actor := auth.UserFromContext(r.Context()).Subject
	if actor == "" {
		actor = "anonymous"
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionRunRestore,
		TargetKind: audit.TargetRun,
		TargetID:   strconv.FormatInt(spawned.GetId(), 10),
		PipelineID: pipelineID,
		RunID:      spawned.GetId(),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"door": "manual", "anchor_run": anchor.GetId(), "from_job": req.FromJob, "actor": actor}),
	})
	s.publish(Event{Type: EventRunStatus, RunID: spawned.GetId(), Status: runStatusName(spawned.GetStatus())})
	writeJSON(w, http.StatusCreated, spawned)
}

// listRuns lists a pipeline's runs (F-07), most recent first.
func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermPipelinesView, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	// A label filter (F-29) is given as repeated label=key=value query params
	// (e.g. ?label=team=backend); a run is returned only when one of its job
	// instances carries every one of the given labels.
	labels, err := labelFilterFromQuery(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid label filter: %v", err)
		return
	}
	response, err := s.clients.Database.ListRuns(r.Context(), &dbpb.ListRunsRequest{PipelineId: pipelineID, Labels: labels})
	if err != nil {
		grpcError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, nonNil(response.GetRuns()))
}

// labelFilterFromQuery parses the repeated label=key=value query params of a
// list request (F-29) into a label map. Each value must be of the form
// key=value (the first '=' separates the key from the value, so a value may
// itself contain '='). An empty or absent filter yields a nil map (no
// filtering).
func labelFilterFromQuery(r *http.Request) (map[string]string, error) {
	params := r.URL.Query()["label"]
	if len(params) == 0 {
		return nil, nil
	}
	labels := make(map[string]string, len(params))
	for _, p := range params {
		key, value, ok := strings.Cut(p, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("%q is not of the form key=value", p)
		}
		labels[key] = value
	}
	return labels, nil
}

// getRun fetches a single run (F-07).
func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	runID, ok := pathID(w, r)
	if !ok {
		return
	}
	run, err := s.clients.Database.GetRun(r.Context(), &dbpb.GetRunRequest{Id: runID})
	if err != nil {
		grpcError(w, err)
		return
	}
	// Gate on the run's own pipeline (F-14): a scoped user sees only runs
	// of pipelines they can view.
	if !s.requireVisiblePipeline(w, r, run.GetPipelineId()) {
		return
	}
	writeJSON(w, http.StatusOK, run)
}

// updateRunRequest is the body of PUT /api/runs/{id}. It carries the retarget
// knobs (moving the run's PENDING jobs to real environments) and the
// release-name overwrite (correcting a run's label after the fact); the
// status/timestamp fields of the Database RPC are driven by the scheduler, not
// by hand. At least one knob is required per call.
type updateRunRequest struct {
	RetargetEnvironment string            `json:"retarget_environment,omitempty"`
	RetargetByKey       map[string]string `json:"retarget_by_key,omitempty"`
	ReleaseName         string            `json:"release_name,omitempty"`
}

// updateRun patches a run (F-07). The operative knobs are the retarget pair
// and the release-name overwrite: a run created against a version snapshot
// that predates a job gaining its environment instantiates jobs with NO
// routing target (no environment, no target group) — the dispatcher queues
// them for an ephemeral worker and no target claims them, stranding them
// pending forever. Retargeting the run's instances at real environments puts
// the pending ones on the agents' pull path (ListPendingByGroup matches
// environment OR group); for TERMINAL runs the knob doubles as a bookkeeping
// correction (the runs list derives each run's Environments column from the
// instances' environment). retarget_by_key repairs jobs INDIVIDUALLY
// (restores a run-wide-flattened run to its intended per-job topology);
// retarget_environment moves ALL instances at once. release_name RENAMES the
// run (the bookkeeping twin: correct a label after the fact — e.g. a run
// created before the inheritance feature). Audited like the other mutating
// run endpoints.
func (s *Server) updateRun(w http.ResponseWriter, r *http.Request) {
	runID, ok := pathID(w, r)
	if !ok {
		return
	}
	// Gate on the run's own pipeline (F-14): a scoped trigger grant
	// covers only its pipelines.
	existing, err := s.clients.Database.GetRun(r.Context(), &dbpb.GetRunRequest{Id: runID})
	if err != nil {
		grpcError(w, err)
		return
	}
	if !s.requireVisiblePipeline(w, r, existing.GetPipelineId()) {
		return
	}
	if !s.requirePipelinePermission(w, r, authz.PermRunsTrigger, existing.GetPipelineId()) {
		return
	}
	var req updateRunRequest
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			httpError(w, http.StatusBadRequest, "invalid body: %v", err)
			return
		}
	}
	if req.RetargetEnvironment == "" && len(req.RetargetByKey) == 0 && req.ReleaseName == "" {
		httpError(w, http.StatusBadRequest, "at least one of retarget_environment, retarget_by_key, or release_name is required")
		return
	}
	run, err := s.clients.Database.UpdateRun(r.Context(), &dbpb.UpdateRunRequest{
		Id:                  runID,
		RetargetEnvironment: req.RetargetEnvironment,
		RetargetByKey:       req.RetargetByKey,
		ReleaseName:         strings.TrimSpace(req.ReleaseName),
	})
	if err != nil {
		grpcError(w, err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionRunRetarget,
		TargetKind: audit.TargetRun,
		TargetID:   strconv.FormatInt(runID, 10),
		RunID:      runID,
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"retarget_environment": req.RetargetEnvironment, "retarget_by_key": req.RetargetByKey, "release_name": req.ReleaseName}),
	})
	s.publish(Event{Type: EventRunStatus, RunID: run.GetId(), Status: runStatusName(run.GetStatus())})
	writeJSON(w, http.StatusOK, run)
}

// listPipelineVersions lists a pipeline's version history (F-11), most recent
// first. Each version is an immutable snapshot of the pipeline's definition at
// that version.
func (s *Server) listPipelineVersions(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermPipelinesView, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	response, err := s.clients.Database.ListPipelineVersions(r.Context(), &dbpb.ListPipelineVersionsRequest{PipelineId: pipelineID})
	if err != nil {
		grpcError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, nonNil(response.GetVersions()))
}

// getPipelineVersion fetches the immutable snapshot of one version of a
// pipeline's definition (F-11).
func (s *Server) getPipelineVersion(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requirePermission(w, r, authz.PermPipelinesView, authz.Resource{PipelineID: pipelineID}) {
		return
	}
	version, err := strconv.ParseInt(r.PathValue("version"), 10, 32)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid version: %v", err)
		return
	}
	versionProto, err := s.clients.Database.GetPipelineVersion(r.Context(), &dbpb.GetPipelineVersionRequest{
		PipelineId: pipelineID,
		Version:    int32(version),
	})
	if err != nil {
		grpcError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, versionProto)
}

// webhookSecretHeader is the header a webhook caller presents the pipeline's
// webhook trigger secret in (F-09).
const webhookSecretHeader = "X-Cdrom-Webhook-Secret"

// webhook starts a run of a pipeline from a webhook trigger (F-09): an
// external POST (e.g. from a git host). The request's JSON body (a flat object
// of string values) is recorded as the run's parameters, so the caller can
// pass a commit, branch, or any other context to the run.
//
// The handler looks up the pipeline's webhook triggers and matches the request
// against them. A trigger may authenticate the caller in two independent
// ways, both of which must hold when both are set:
//
//   - a non-empty secret: the presented secret (in the X-Cdrom-Webhook-Secret
//     header) must match it (constant-time, to avoid a timing oracle);
//   - a non-empty oidc_issuer: the caller must present an OIDC Bearer token
//     that verifies against that issuer and whose claims satisfy the
//     trigger's oidc_claims (a value of "*" is a wildcard matching any value,
//     including the claim being absent).
//
// A trigger with neither a secret nor an oidc_issuer is open: any POST starts
// a run. A matched trigger starts a run via the scheduler's TriggerRun RPC
// (which atomically deduplicates it); when the caller authenticated with an
// OIDC token the token's flattened claims are recorded on the run (and its
// job instances) so the API can stamp them (prefixed with upstream_) onto the
// job tokens it hands to execution targets. A pipeline with no webhook
// trigger is rejected with 404.
func (s *Server) webhook(w http.ResponseWriter, r *http.Request) {
	pipelineID, ok := pathID(w, r)
	if !ok {
		return
	}
	pipeline, err := s.clients.Database.GetPipeline(r.Context(), &dbpb.GetPipelineRequest{Id: pipelineID})
	if err != nil {
		grpcError(w, err)
		return
	}
	// Find the pipeline's webhook triggers.
	var webhookTriggers []*dbpb.Trigger
	for _, trigger := range pipeline.GetTriggers() {
		if trigger.GetType() == dbpb.TriggerType_TRIGGER_TYPE_WEBHOOK {
			webhookTriggers = append(webhookTriggers, trigger)
		}
	}
	if len(webhookTriggers) == 0 {
		httpError(w, http.StatusNotFound, "pipeline has no webhook trigger")
		return
	}
	// Match the request against the webhook triggers. A trigger is matched
	// when every credential it sets is satisfied: a set secret must equal the
	// presented secret (constant-time), and a set oidc_issuer must have a
	// verifying Bearer token whose claims satisfy the trigger's oidc_claims.
	// A trigger with neither is open (any request matches it).
	secret := r.Header.Get(webhookSecretHeader)
	token := httpBearerToken(r)
	var matched *dbpb.Trigger
	var upstreamClaims map[string]any
	for _, trigger := range webhookTriggers {
		if !webhookTriggerMatches(trigger, secret, token, r.Context(), s.webhookOIDC, &upstreamClaims) {
			continue
		}
		matched = trigger
		break
	}
	if matched == nil {
		httpError(w, http.StatusUnauthorized, "webhook request matched no trigger")
		return
	}
	// The request body is a flat object of string values, recorded as the
	// run's parameters. An empty body is allowed (a run with the trigger's
	// static params only).
	var payload map[string]string
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil && !errors.Is(err, io.EOF) {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	// Merge the trigger's static params (the payload overrides them on a key
	// collision).
	params := make(map[string]string, len(matched.GetParams())+len(payload))
	for k, v := range matched.GetParams() {
		params[k] = v
	}
	for k, v := range payload {
		params[k] = v
	}
	// Refresh-on-run (F-21.5.3): for an externally-sourced pipeline, sync the
	// source FIRST so the run executes the latest reviewed definition. A
	// failure does NOT block the run (last good definition; error recorded on
	// the source state). No-op for UI-authored pipelines.
	s.refreshOnRun(r.Context(), pipelineID)
	run, err := s.clients.Scheduler.TriggerRun(r.Context(), &schedpb.TriggerRunRequest{
		PipelineId:     pipelineID,
		TriggerName:    matched.GetName(),
		TriggerType:    dbpb.TriggerType_TRIGGER_TYPE_WEBHOOK,
		Params:         params,
		UpstreamClaims: upstreamClaimsToStruct(upstreamClaims),
	})
	if err != nil {
		grpcError(w, err)
		return
	}
	// The webhook's actor is the caller's OIDC subject (when the trigger
	// authenticated with an OIDC token) or a synthetic "system:webhook"
	// identity (a secret-authenticated or open trigger).
	webhookActor := "system:webhook"
	webhookActorKind := audit.ActorKindSystem
	if subject, ok := upstreamClaims["sub"].(string); ok && subject != "" {
		webhookActor = subject
		webhookActorKind = audit.ActorKindUser
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionRunTrigger,
		TargetKind: audit.TargetRun,
		TargetID:   strconv.FormatInt(run.GetId(), 10),
		PipelineID: pipelineID,
		RunID:      run.GetId(),
		Outcome:    audit.OutcomeSuccess,
		Actor:      webhookActor,
		ActorKind:  webhookActorKind,
		Details:    auditJSON(map[string]any{"trigger": matched.GetName(), "params": params}),
	})
	s.publish(Event{Type: EventRunStatus, RunID: run.GetId(), Status: runStatusName(run.GetStatus())})
	writeJSON(w, http.StatusCreated, run)
}

// webhookTriggerMatches reports whether a webhook trigger is satisfied by the
// presented secret and OIDC token. A trigger with neither a secret nor an
// oidc_issuer is open and always matches. When the trigger sets an
// oidc_issuer the caller's Bearer token is verified against it and its claims
// (flattened to dot-addressed string values) are matched against the
// trigger's oidc_claims (a value of "*" is a wildcard); on a match the token's
// full structured claims are written to upstreamClaims (so the caller can
// record them on the run). A set secret must additionally equal the presented
// secret (constant-time).
func webhookTriggerMatches(trigger *dbpb.Trigger, secret, token string, ctx context.Context, verifier webhookTokenVerifier, upstreamClaims *map[string]any) bool {
	issuer := trigger.GetOidcIssuer()
	if issuer != "" {
		if token == "" {
			return false
		}
		claims, err := verifier.verifyToken(ctx, issuer, token)
		if err != nil {
			return false
		}
		// Match against the flattened claims (a trigger's oidc_claims are
		// dot-addressed string values); record the raw structured claims so a
		// complex claim (an object or a list) keeps its shape on the run.
		if !oidcClaimsMatch(flattenClaims(claims), trigger.GetOidcClaims()) {
			return false
		}
		if upstreamClaims != nil {
			*upstreamClaims = claims
		}
	}
	if trigger.GetSecret() != "" {
		if subtle.ConstantTimeCompare([]byte(secret), []byte(trigger.GetSecret())) != 1 {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

// paramValueRequest is the JSON form of a single step param value: either a
// scalar String or a list of Strings (by convention, only one is set).
type paramValueRequest struct {
	String  string   `json:"string,omitempty"`
	Strings []string `json:"strings,omitempty"`
}

// jobStepRequest is the JSON form of a single execution step. Type selects the
// step handler that runs the step; empty means the built-in "shell" handler.
// Timeout is a duration string (e.g. "30s", "5m"); empty means no per-step
// timeout. Handler-specific settings live in Params, not in the step's own
// fields, so a new step type can be added without changing the request schema.
// The built-in shell handler reads its command, args, and shell from Params:
//   - "command" (string) — the executable to run (required for the shell
//     handler).
//   - "args" (list of strings) — the command's arguments, in order.
//   - "shell" (string) — when set, the command is run through this shell
//     instead of directly: the target executes `<shell> <args> <command>`
//     (e.g. shell "pwsh", args ["-NoProfile", "-Command"], command
//     "Get-ChildItem"). Empty means run command directly (no shell).
type jobStepRequest struct {
	// Name is the step's user-definable name (F-21.1.2): the executor keys its
	// condition context by it, and a file-imported step's name is its key in the
	// job's steps map. It is preserved through the round-trip (export → import).
	Name         string            `json:"name,omitempty"`
	Type         string            `json:"type,omitempty"`
	Workdir      string            `json:"workdir,omitempty"`
	Env          map[string]string `json:"env,omitempty"`
	Timeout      string            `json:"timeout,omitempty"`
	Condition    string            `json:"condition,omitempty"`
	IgnoreFailed bool              `json:"ignore_failed,omitempty"`
	// Once (F-01) marks the step to run on at most one target of a job that
	// fans out to an agent group: the first target to claim the step's slot
	// runs it, the others skip it.
	Once   bool                          `json:"once,omitempty"`
	Params map[string]*paramValueRequest `json:"params,omitempty"`
}

// jobRequest is the body of POST /api/jobs. Spec is the execution spec to
// snapshot onto the job; when omitted the job has no steps and succeeds
// without doing any work. DependsOn (F-06) is a minimal, single-level
// dependency mechanism ahead of F-08's full DAG/`needs`: when non-empty the
// job is held pending until every dependency succeeds — see
// docs/Architecture.md.
type jobRequest struct {
	PipelineID  int64   `json:"pipeline_id"`
	Name        string  `json:"name"`
	TargetGroup string  `json:"target_group"`
	DependsOn   []int64 `json:"depends_on,omitempty"`
	// Key is the job's stable, pipeline-scoped identifier (F-08); required
	// when the job belongs to a pipeline and is referenced by other jobs'
	// needs.
	Key   string          `json:"key,omitempty"`
	Needs []string        `json:"needs,omitempty"`
	Spec  *jobSpecRequest `json:"spec,omitempty"`
}

// jobSpecRequest is the JSON form of a job's execution spec. Timeout is a
// duration string (e.g. "30s", "5m") bounding the whole job (all steps
// combined); empty means no job-level timeout. Retry is the job's retry
// policy (F-04); when omitted the job is never retried. ConcurrencyKeys are
// the job's concurrency keys (F-16): named, global locks that serialize this
// job against other jobs (in any pipeline or run) that share a key.
type jobSpecRequest struct {
	Steps        []jobStepRequest    `json:"steps,omitempty"`
	Timeout      string              `json:"timeout,omitempty"`
	Retry        *retryPolicyRequest `json:"retry,omitempty"`
	IgnoreFailed bool                `json:"ignore_failed,omitempty"`
	// FailureMode is the job's failure mode (F-01): "all" (default),
	// "best_effort", or "any"; empty means the job inherits the pipeline's.
	FailureMode string `json:"failure_mode,omitempty"`
	// StepBarrier, when true, makes a job that fans out to an agent group
	// synchronize its agents at each step boundary (F-01).
	StepBarrier bool `json:"step_barrier,omitempty"`
	// ConcurrencyKeys are the job's concurrency keys (F-16): named, global
	// locks that serialize this job against other jobs that share a key.
	ConcurrencyKeys []string `json:"concurrency_keys,omitempty"`
	// Branch, when true, makes the job react to its dependencies' outcomes
	// (F-22) instead of being skipped when one fails: the job is released
	// (once every dependency is terminal) and its step conditions route on
	// the real outcomes via {{ .deps.<key>.status }}.
	Branch bool `json:"branch,omitempty"`
}

// retryPolicyRequest is the JSON form of a job's retry policy (F-04).
// MaxAttempts is the number of retries after the initial attempt (0 means the
// job is never retried); Backoff is a duration string (e.g. "10s") to wait
// before each retry (empty means retries are dispatched immediately).
type retryPolicyRequest struct {
	MaxAttempts int    `json:"max_attempts,omitempty"`
	Backoff     string `json:"backoff,omitempty"`
}

// toProtoSpec converts the JSON spec into the proto JobSpec carried to the
// scheduler. It returns nil when the spec is absent and has no steps, no job
// level timeout, no retry policy, and no concurrency keys.
func (r *jobSpecRequest) toProtoSpec() (*dbpb.JobSpec, error) {
	if r == nil || (len(r.Steps) == 0 && r.Timeout == "" && r.Retry == nil && len(r.ConcurrencyKeys) == 0 && r.FailureMode == "" && !r.StepBarrier && !r.Branch) {
		return nil, nil
	}
	spec := &dbpb.JobSpec{}
	spec.ConcurrencyKeys = r.ConcurrencyKeys
	spec.FailureMode = failureModeFromName(r.FailureMode)
	spec.StepBarrier = r.StepBarrier
	spec.Branch = r.Branch
	if r.Timeout != "" {
		duration, err := time.ParseDuration(r.Timeout)
		if err != nil {
			return nil, fmt.Errorf("spec: invalid timeout %q: %w", r.Timeout, err)
		}
		spec.Timeout = durationpb.New(duration)
	}
	if r.Retry != nil {
		retry := &dbpb.RetryPolicy{MaxAttempts: int32(r.Retry.MaxAttempts)}
		if r.Retry.Backoff != "" {
			duration, err := time.ParseDuration(r.Retry.Backoff)
			if err != nil {
				return nil, fmt.Errorf("spec: invalid retry backoff %q: %w", r.Retry.Backoff, err)
			}
			retry.Backoff = durationpb.New(duration)
		}
		spec.Retry = retry
	}
	spec.IgnoreFailed = r.IgnoreFailed
	for i, step := range r.Steps {
		// A command is required for the built-in shell handler (the default
		// when type is empty); other step types may carry their work in
		// params instead.
		if step.Type == "" && paramString(step.Params, "command") == "" {
			return nil, fmt.Errorf("spec: step %d: command is required", i)
		}
		protoStep := &dbpb.JobStep{
			Name:         step.Name,
			Type:         step.Type,
			Workdir:      step.Workdir,
			Env:          step.Env,
			Condition:    step.Condition,
			IgnoreFailed: step.IgnoreFailed,
			Once:         step.Once,
			Params:       paramsToProto(step.Params),
		}
		if step.Timeout != "" {
			duration, err := time.ParseDuration(step.Timeout)
			if err != nil {
				return nil, fmt.Errorf("spec: step %d: invalid timeout %q: %w", i, step.Timeout, err)
			}
			protoStep.Timeout = durationpb.New(duration)
		}
		spec.Steps = append(spec.Steps, protoStep)
	}
	return spec, nil
}

// paramsToProto converts the JSON params map into the proto params map.
func paramsToProto(in map[string]*paramValueRequest) map[string]*dbpb.ParamValue {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]*dbpb.ParamValue, len(in))
	for k, v := range in {
		out[k] = &dbpb.ParamValue{
			String_: v.String,
			Strings: v.Strings,
		}
	}
	return out
}

// paramString returns the string value of a param, or "" if the param is
// absent or not a string.
func paramString(in map[string]*paramValueRequest, key string) string {
	if v := in[key]; v != nil {
		return v.String
	}
	return ""
}

func (s *Server) submitJob(w http.ResponseWriter, r *http.Request) {
	var req jobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	// A job that belongs to a pipeline is a job definition (pipelines.can-edit);
	// a standalone job triggers work (runs.can-trigger).
	if req.PipelineID > 0 {
		if !s.requirePermission(w, r, authz.PermPipelinesEdit, authz.Resource{PipelineID: req.PipelineID}) {
			return
		}
	} else {
		if !s.requirePermission(w, r, authz.PermRunsTrigger, authz.Resource{}) {
			return
		}
	}
	spec, err := req.Spec.toProtoSpec()
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid spec: %v", err)
		return
	}
	// A job that belongs to a pipeline is a job *definition* (F-08): it is
	// persisted on the pipeline (via the database service) and becomes part of
	// the pipeline's DAG, from which runs create job instances. It is not
	// dispatched on its own. A job with no pipeline is a standalone job and is
	// created and dispatched by the scheduler.
	if req.PipelineID > 0 {
		created, err := s.clients.Database.CreateJob(r.Context(), &dbpb.CreateJobRequest{
			PipelineId:  req.PipelineID,
			Name:        req.Name,
			TargetGroup: req.TargetGroup,
			DependsOn:   req.DependsOn,
			Key:         req.Key,
			Needs:       req.Needs,
			Spec:        spec,
		})
		if err != nil {
			grpcError(w, err)
			return
		}
		s.publish(Event{Type: EventJobStatus, JobID: created.GetId(), Status: jobStatusName(created.GetStatus())})
		writeJSON(w, http.StatusCreated, created)
		return
	}
	job, err := s.clients.Scheduler.SubmitJob(r.Context(), &schedpb.SubmitJobRequest{
		PipelineId:  req.PipelineID,
		Name:        req.Name,
		TargetGroup: req.TargetGroup,
		DependsOn:   req.DependsOn,
		Key:         req.Key,
		Needs:       req.Needs,
		Spec:        spec,
	})
	if err != nil {
		grpcError(w, err)
		return
	}
	// A standalone job submit triggers work (F-15): record it as a run trigger
	// with the job as the target.
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionRunTrigger,
		TargetKind: audit.TargetJob,
		TargetID:   strconv.FormatInt(job.GetId(), 10),
		TargetName: job.GetName(),
		PipelineID: job.GetPipelineId(),
		RunID:      job.GetRunId(),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"trigger": "manual", "target_group": req.TargetGroup}),
	})
	s.publish(Event{Type: EventJobStatus, JobID: job.GetId(), Status: jobStatusName(job.GetStatus())})
	writeJSON(w, http.StatusCreated, job)
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	req := &schedpb.ListJobsRequest{}
	if value := query.Get("pipeline_id"); value != "" {
		if id, err := strconv.ParseInt(value, 10, 64); err == nil {
			if !s.requirePermission(w, r, authz.PermPipelinesView, authz.Resource{PipelineID: id}) {
				return
			}
			req.PipelineId = id
		}
	} else {
		// Unfiltered list: restrict to the caller's visible pipelines
		// (F-14) so a scoped user sees only their own jobs.
		visible, err := s.visiblePipelineIDs(r.Context(), r)
		if err != nil {
			httpError(w, http.StatusInternalServerError, "authorization: %v", err)
			return
		}
		req.PipelineIds = visible
		req.Restricted = visible != nil
	}
	if value := query.Get("status"); value != "" {
		req.Status = jobStatusFromName(value)
	}
	response, err := s.clients.Scheduler.ListJobs(r.Context(), req)
	if err != nil {
		grpcError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, nonNil(response.GetJobs()))
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	jobID, ok := pathID(w, r)
	if !ok {
		return
	}
	job, err := s.clients.Scheduler.GetJob(r.Context(), &schedpb.GetJobRequest{Id: jobID})
	if err != nil {
		grpcError(w, err)
		return
	}
	// Gate on the job's own pipeline (F-14): a scoped user sees only jobs
	// of pipelines they can view.
	if !s.requireVisiblePipeline(w, r, job.GetPipelineId()) {
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) cancelJob(w http.ResponseWriter, r *http.Request) {
	jobID, ok := pathID(w, r)
	if !ok {
		return
	}
	if _, ok := s.requireJobPermission(w, r, jobID, authz.PermRunsCancel); !ok {
		return
	}
	job, err := s.clients.Scheduler.CancelJob(r.Context(), &schedpb.CancelJobRequest{Id: jobID})
	if err != nil {
		grpcError(w, err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionJobCancel,
		TargetKind: audit.TargetJob,
		TargetID:   strconv.FormatInt(job.GetId(), 10),
		TargetName: job.GetName(),
		PipelineID: job.GetPipelineId(),
		RunID:      job.GetRunId(),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"status": jobStatusName(job.GetStatus())}),
	})
	s.publish(Event{Type: EventJobStatus, JobID: job.GetId(), Status: jobStatusName(job.GetStatus())})
	writeJSON(w, http.StatusOK, job)
}

// rerunJob re-runs a finished job (F-04): it resets the job to pending with a
// fresh attempt and re-dispatches it, so the job runs again with the same
// spec. Only jobs in a terminal state can be re-run.
func (s *Server) rerunJob(w http.ResponseWriter, r *http.Request) {
	jobID, ok := pathID(w, r)
	if !ok {
		return
	}
	if _, ok := s.requireJobPermission(w, r, jobID, authz.PermRunsTrigger); !ok {
		return
	}
	job, err := s.clients.Scheduler.RerunJob(r.Context(), &schedpb.RerunJobRequest{Id: jobID})
	if err != nil {
		grpcError(w, err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionJobRerun,
		TargetKind: audit.TargetJob,
		TargetID:   strconv.FormatInt(job.GetId(), 10),
		TargetName: job.GetName(),
		PipelineID: job.GetPipelineId(),
		RunID:      job.GetRunId(),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"status": jobStatusName(job.GetStatus()), "attempt": job.GetAttempt()}),
	})
	s.publish(Event{Type: EventJobStatus, JobID: job.GetId(), Status: jobStatusName(job.GetStatus())})
	writeJSON(w, http.StatusOK, job)
}

// approvalRequest is the body of POST /api/jobs/{id}/approve and
// /api/jobs/{id}/reject (F-13): an optional free-text reason the user gives
// for the decision.
type approvalRequest struct {
	Reason string `json:"reason,omitempty"`
}

// approveJob approves a job that is awaiting approval (F-13): it records the
// decision (approved), the actor (the authenticated user), and an optional
// reason on the job (via the scheduler, which persists it and appends a
// job_status event to the shared event log, F-23). The execution target waiting
// at the gate observes the decision on its next poll and continues the job.
// Only a job that is still awaiting approval can be approved; a job that is no
// longer awaiting approval (it was cancelled, or the gate was already
// resolved) is left untouched.
func (s *Server) approveJob(w http.ResponseWriter, r *http.Request) {
	s.resolveApproval(w, r, "approved")
}

// rejectJob rejects a job that is awaiting approval (F-13): it records the
// decision (rejected), the actor, and an optional reason on the job. The
// execution target waiting at the gate observes the decision and fails the
// job. Only a job that is still awaiting approval can be rejected.
func (s *Server) rejectJob(w http.ResponseWriter, r *http.Request) {
	s.resolveApproval(w, r, "rejected")
}

// resolveApproval is the shared implementation of the approve/reject
// endpoints (F-13/F-27). It records the decision (approved or rejected), the
// actor (the authenticated user, via auth.UserFromContext), and an optional
// reason on the job (via the scheduler's ResolveApproval, which persists it
// and appends a job_status event to the shared event log, F-23). Beyond the
// F-14 permission (jobs.can-approve / jobs.can-reject), when the gate declares
// APPROVER REFERENCES (F-27) the actor must ALSO be in the gate's authorized
// set — resolved NOW, at decision time (group members ∪ claim-derived members
// ∪ role holders ∪ named individuals). Under QUORUM (K > 1) an approval does
// not resolve the gate until K distinct authorized approvers have approved; a
// rejection always resolves it immediately. The actor is the authenticated
// user's subject; when authentication is disabled there is no actor (the
// decision is recorded with an empty actor) and the F-27 membership check is
// vacuous (everyone is "allowed" by the absence of a restricting set), so the
// F-13 baseline holds.
func (s *Server) resolveApproval(w http.ResponseWriter, r *http.Request, decision string) {
	jobID, ok := pathID(w, r)
	if !ok {
		return
	}
	// Approving requires jobs.can-approve; rejecting requires jobs.can-reject.
	permission := authz.PermJobsApprove
	if decision == "rejected" {
		permission = authz.PermJobsReject
	}
	var req approvalRequest
	// The body is optional (a reason is not required); an empty or absent body
	// is fine.
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	user := auth.UserFromContext(r.Context())
	actor := user.Subject

	// Learn the CURRENT gate's approver references, quorum depth, step, and
	// attempt (needed for F-27 authorization and the quorum vote ledger).
	// Fetch first so the permission gate can scope to the job's pipeline.
	jobResp, err := s.clients.Scheduler.GetJob(r.Context(), &schedpb.GetJobRequest{Id: jobID})
	if err != nil {
		grpcError(w, err)
		return
	}
	if !s.requirePipelinePermission(w, r, permission, jobResp.GetPipelineId()) {
		return
	}
	gateRefs := jobResp.GetApprovalApprovers()
	quorum := int(jobResp.GetApprovalQuorum())
	gateStep := jobResp.GetApprovalStep()
	attempt := jobResp.GetAttempt()

	// F-27 membership: when the gate declares approver references, the actor
	// must be in the authorized set (RESOLVED AT DECISION TIME) in addition to
	// holding the F-14 permission above. Outside the set → 403.
	if len(gateRefs) > 0 {
		authorized, err := s.isAuthorizedApprover(r.Context(), user, gateRefs)
		if err != nil {
			grpcError(w, err)
			return
		}
		if !authorized {
			httpError(w, http.StatusForbidden, "not an authorized approver for this gate")
			return
		}
	}

	// F-27 quorum: a REJECTION always resolves the gate immediately. An
	// APPROVAL resolves it when the gate has no quorum (K <= 1, the F-13
	// baseline: a single approval decides) OR, under K > 1, once K DISTINCT
	// authorized approvers have approved. Count the distinct approvals already
	// cast (from the ledger) plus this one.
	resolveNow := decision == "rejected"
	if !resolveNow { // decision == "approved"
		if quorum <= 1 {
			resolveNow = true
		} else {
			distinct, err := s.distinctApprovedActors(r.Context(), jobID, gateStep, attempt)
			if err != nil {
				grpcError(w, err)
				return
			}
			count := len(distinct)
			if !containsString(distinct, actor) {
				count++
			}
			resolveNow = count >= quorum
		}
	}

	var job *schedpb.Job
	if resolveNow {
		// The gate resolves: the scheduler casts the resolving vote (under
		// quorum) and flips the job out of awaiting_approval (persists the
		// decision + publishes the job_status event, F-23).
		job, err = s.clients.Scheduler.ResolveApproval(r.Context(), &schedpb.ResolveApprovalRequest{
			Id:       jobID,
			Decision: decision,
			Actor:    actor,
			Reason:   req.Reason,
			Step:     gateStep,
			Attempt:  attempt,
		})
		if err != nil {
			grpcError(w, err)
			return
		}
	} else {
		// Intermediate quorum approval: RECORD the vote in the ledger (so the
		// distinct count grows) but do NOT flip the gate — it stays
		// awaiting_approval until K distinct approvals accrue.
		if _, err := s.clients.Database.CastApprovalVote(r.Context(), &dbpb.CastApprovalVoteRequest{
			JobId:    jobID,
			Step:     gateStep,
			Attempt:  attempt,
			Actor:    actor,
			Decision: decision,
		}); err != nil {
			grpcError(w, err)
			return
		}
		job, err = s.clients.Scheduler.GetJob(r.Context(), &schedpb.GetJobRequest{Id: jobID})
		if err != nil {
			grpcError(w, err)
			return
		}
	}

	action := audit.ActionJobApprove
	if decision == "rejected" {
		action = audit.ActionJobReject
	}
	s.recordAudit(r, audit.Event{
		Action:     action,
		TargetKind: audit.TargetJob,
		TargetID:   strconv.FormatInt(job.GetId(), 10),
		TargetName: job.GetName(),
		PipelineID: job.GetPipelineId(),
		RunID:      job.GetRunId(),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"decision": decision, "reason": req.Reason, "status": jobStatusName(job.GetStatus()), "resolved_now": resolveNow}),
	})
	if resolveNow {
		s.publish(Event{Type: EventJobStatus, JobID: job.GetId(), Status: jobStatusName(job.GetStatus())})
	}
	writeJSON(w, http.StatusOK, job)
}

// isAuthorizedApprover reports whether the actor is in the gate's AUTHORIZED
// SET (F-27), resolved at decision time: the union of (a) the effective
// members of every referenced GROUP (manual ∪ claim-derived), (b) everyone
// HOLDING every referenced ROLE, and (c) the NAMED INDIVIDUALS (matched
// against the actor's subject and email). The actor satisfies the set if ANY
// reference matches. References are opaque strings; a group that no longer
// exists contributes no members (its reference simply does not match).
func (s *Server) isAuthorizedApprover(ctx context.Context, user auth.User, refs []string) (bool, error) {
	// Candidate identities for the actor: its subject and email (a member
	// reference may name either).
	idents := map[string]struct{}{}
	for _, id := range []string{user.Subject, user.Email} {
		if id != "" {
			idents[id] = struct{}{}
		}
	}
	// The actor's EFFECTIVE roles: the token's roles claim PLUS the roles
	// derived from the actor's live token claims via the configured F-14 claim
	// mapping (and, as a fallback for principals whose presented token carries
	// no claims — e.g. an API key — the roles derived from their OBSERVED
	// claims). Computed once; role references are checked against it.
	effRoles := map[string]struct{}{}
	for _, ro := range user.Roles {
		effRoles[ro] = struct{}{}
	}
	for _, rc := range s.roleClaimConfigs() {
		for _, cv := range user.Claims[rc.RoleClaim] {
			if role := s.claimMappedRole(cv); role != "" {
				effRoles[role] = struct{}{}
			}
		}
		if vals, err := s.observedClaimValues(ctx, user.Subject, rc.RoleClaim); err == nil {
			for _, cv := range vals {
				if role := s.claimMappedRole(cv); role != "" {
					effRoles[role] = struct{}{}
				}
			}
		}
	}
	hasDB := s.clients.Database != nil
	for _, ref := range refs {
		switch {
		case strings.HasPrefix(ref, "group:"):
			if !hasDB {
				continue
			}
			gname := strings.TrimPrefix(ref, "group:")
			resp, err := s.clients.Database.EffectiveApprovalGroupMembers(ctx, &dbpb.EffectiveApprovalGroupMembersRequest{Name: gname})
			if err != nil {
				if st, ok := status.FromError(err); ok && st.Code() == codes.NotFound {
					continue // the group no longer exists: contributes no members
				}
				return false, err
			}
			for _, m := range resp.GetMembers() {
				if _, ok := idents[m]; ok {
					return true, nil
				}
			}
		case strings.HasPrefix(ref, "role:"):
			rname := strings.TrimPrefix(ref, "role:")
			if _, ok := effRoles[rname]; ok {
				return true, nil
			}
		default:
			// A bare user identifier matches the actor's subject or email.
			if _, ok := idents[ref]; ok {
				return true, nil
			}
		}
	}
	return false, nil
}

// distinctApprovedActors returns the DISTINCT actors who have voted "approved"
// for the job's CURRENT gate (F-27 quorum), read from the vote ledger.
func (s *Server) distinctApprovedActors(ctx context.Context, jobID int64, step string, attempt int32) ([]string, error) {
	if s.clients.Database == nil {
		return nil, nil
	}
	resp, err := s.clients.Database.ListApprovalVotes(ctx, &dbpb.ListApprovalVotesRequest{
		JobId:   jobID,
		Step:    step,
		Attempt: attempt,
	})
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	var out []string
	for _, v := range resp.GetVotes() {
		if v.GetDecision() != "approved" {
			continue
		}
		a := v.GetActor()
		if _, ok := seen[a]; ok {
			continue
		}
		seen[a] = struct{}{}
		out = append(out, a)
	}
	return out, nil
}

// roleClaimConfigs returns the F-14 role-claim configurations of every
// configured OIDC provider (nil when the config is unavailable). Claim
// mapping is per-provider: a token from one provider is shaped by that
// provider's mapping, but approval authorization looks at the actor's
// claims generically, so every provider's mapping is consulted.
func (s *Server) roleClaimConfigs() []config.RolesConfig {
	if s.cfg == nil {
		return nil
	}
	all := s.cfg.Auth.AllProviders()
	out := make([]config.RolesConfig, 0, len(all))
	for _, p := range all {
		if p.Roles.RoleClaim != "" {
			out = append(out, p.Roles)
		}
	}
	return out
}

// claimMappedRole returns the role name a claim VALUE maps to under any of
// the configured providers' F-14 mappings (the explicit RoleMappings entry
// when present, otherwise the value itself when RoleClaimAsNames is set,
// otherwise ""). The first provider (in config order) that maps the value
// wins.
func (s *Server) claimMappedRole(value string) string {
	for _, roles := range s.roleClaimConfigs() {
		if role, ok := roles.RoleMappings[value]; ok {
			return role
		}
		if roles.RoleClaimAsNames {
			return value
		}
	}
	return ""
}

// observedClaimValues returns the distinct claim VALUES observed for a
// principal's subject under a claim name (F-27), or nil when the Database
// client is unavailable.
func (s *Server) observedClaimValues(ctx context.Context, subject, claimName string) ([]string, error) {
	if s.clients.Database == nil || claimName == "" {
		return nil, nil
	}
	resp, err := s.clients.Database.ObservedClaimsFor(ctx, &dbpb.ObservedClaimsForRequest{
		PrincipalSubject: subject,
		ClaimName:        claimName,
	})
	if err != nil {
		return nil, err
	}
	return resp.GetValues(), nil
}

// containsString reports whether ss contains x.
func containsString(ss []string, x string) bool {
	for _, s := range ss {
		if s == x {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Agents
// ---------------------------------------------------------------------------

func (s *Server) listAgents(w http.ResponseWriter, r *http.Request) {
	if !s.requirePermission(w, r, authz.PermAgentsView, authz.Resource{}) {
		return
	}
	response, err := s.clients.Database.ListAgents(r.Context(), &dbpb.ListAgentsRequest{
		Group: r.URL.Query().Get("group"),
	})
	if err != nil {
		grpcError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, nonNil(response.GetAgents()))
}

// ---------------------------------------------------------------------------
// Artifacts
// ---------------------------------------------------------------------------

func (s *Server) listJobArtifacts(w http.ResponseWriter, r *http.Request) {
	jobID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requireVisibleJob(w, r, jobID) {
		return
	}
	// Translated from the storage_object records (F-21.6 storage redesign):
	// the job's namespace is its id; the KIND filter keeps the listing to
	// artifacts (excluding the job's log files, which have their own
	// endpoint).
	objects, err := s.resolver.listFiles(r.Context(), strconv.FormatInt(jobID, 10), "artifact")
	if err != nil {
		grpcError(w, err)
		return
	}
	type fileView struct {
		Namespace   string `json:"namespace"`
		Name        string `json:"name"`
		Size        int64  `json:"size"`
		ContentType string `json:"contentType,omitempty"`
		CreatedAt   string `json:"createdAt,omitempty"`
	}
	views := make([]fileView, 0, len(objects))
	for _, o := range objects {
		v := fileView{Namespace: o.GetNamespace(), Name: o.GetName(), Size: o.GetSize()}
		if ct := contentTypeByName(o.GetName()); ct != "" {
			v.ContentType = ct
		}
		if ts := o.GetCreatedAt(); ts != nil {
			v.CreatedAt = ts.AsTime().UTC().Format(time.RFC3339)
		}
		views = append(views, v)
	}
	writeJSON(w, http.StatusOK, views)
}

// ---------------------------------------------------------------------------
// Job logs
// ---------------------------------------------------------------------------

// listJobLogs lists a job's log files (one per step plus the combined
// job.log) via the storage_object records (F-21.6 storage redesign). Once a
// re-run or retry archives an attempt (F-04 log history), the archived
// records carry a "#<gen>" suffix on their names; the CURRENT attempt's
// records keep the canonical names. The listing stays a flat array sorted
// newest-first (consumers read ".[].name"), so the UI derives the attempt
// picker by splitting the suffix client-side.
func (s *Server) listJobLogs(w http.ResponseWriter, r *http.Request) {
	jobID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requireVisibleJob(w, r, jobID) {
		return
	}
	objects, err := s.resolver.listFiles(r.Context(), strconv.FormatInt(jobID, 10), "log")
	if err != nil {
		grpcError(w, err)
		return
	}
	type logView struct {
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
		Size      int64  `json:"size"`
		CreatedAt string `json:"createdAt,omitempty"`
	}
	views := make([]logView, 0, len(objects))
	for _, o := range objects {
		v := logView{Namespace: o.GetNamespace(), Name: o.GetName(), Size: o.GetSize()}
		if ts := o.GetCreatedAt(); ts != nil {
			v.CreatedAt = ts.AsTime().UTC().Format(time.RFC3339)
		}
		views = append(views, v)
	}
	writeJSON(w, http.StatusOK, views)
}

// getJobLog streams a job's log file (a step's output or the combined
// job.log) to the caller. The name is the log file name, e.g. "<step-name>.log"
// or "job.log".
func (s *Server) getJobLog(w http.ResponseWriter, r *http.Request) {
	jobID, ok := pathID(w, r)
	if !ok {
		return
	}
	if !s.requireVisibleJob(w, r, jobID) {
		return
	}
	name := r.PathValue("name")
	if name == "" {
		httpError(w, http.StatusBadRequest, "log name is required")
		return
	}
	// Translate the (job, log) coordinate to the log's blob uid (F-21.6
	// storage redesign), then stream the blob's bytes to the response body.
	rec, err := s.resolver.getFile(r.Context(), strconv.FormatInt(jobID, 10), name)
	if err != nil && name == jobLogName {
		// Alias: named agents persist the combined log as
		// "job.log.<agent>" (F-02 separation), so a plain "job.log" request
		// (the e2e harness, older clients) resolves to the newest
		// agent-scoped combined log when no job-level record exists.
		if objects, lerr := s.resolver.listFiles(r.Context(), strconv.FormatInt(jobID, 10), "log"); lerr == nil {
			for _, o := range objects {
				if strings.HasPrefix(o.GetName(), jobLogName+".") {
					rec, err = o, nil
					break
				}
			}
		}
	}
	if err != nil {
		grpcError(w, err)
		return
	}
	stream, err := s.clients.Artifacts.GetBlob(r.Context(), &artifactspb.BlobRef{Id: rec.GetUid()})
	if err != nil {
		grpcError(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			return
		}
		if err != nil {
			return
		}
		if _, err := w.Write(chunk.GetData()); err != nil {
			return
		}
	}
}

// ---------------------------------------------------------------------------
// Secrets
// ---------------------------------------------------------------------------

// encryptSecretRequest is the body of POST /api/secrets/encrypt: a plaintext
// value to encrypt with the API's secret store (F-12).
type encryptSecretRequest struct {
	Value string `json:"value"`
}

// encryptSecretResponse is the response of POST /api/secrets/encrypt: the
// ciphertext for the supplied value. The ciphertext is self-describing (it
// carries the nonce) and is what a pipeline's secret declaration stores.
type encryptSecretResponse struct {
	Ciphertext string `json:"ciphertext"`
}

// encryptSecret encrypts a value through the API's secret store (F-12) and
// returns the ciphertext. It lets an authenticated user produce the ciphertext
// for a secret value without it ever being persisted by the API. When no
// secrets key is configured the API cannot encrypt and rejects the request.
func (s *Server) encryptSecret(w http.ResponseWriter, r *http.Request) {
	if !s.requirePermission(w, r, authz.PermSecretsManage, authz.Resource{}) {
		return
	}
	var req encryptSecretRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	if s.secretStore == nil {
		httpError(w, http.StatusBadRequest, "secrets are not supported: no secret store is available")
		return
	}
	ciphertext, err := s.secretStore.Encrypt(r.Context(), req.Value)
	if err != nil {
		httpError(w, http.StatusInternalServerError, "encrypt: %v", err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionSecretEncrypt,
		TargetKind: audit.TargetSecret,
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"value": "[REDACTED]"}),
	})
	writeJSON(w, http.StatusOK, encryptSecretResponse{Ciphertext: ciphertext})
}

// ---------------------------------------------------------------------------
// Audit log (F-15)
// ---------------------------------------------------------------------------

// listAudit queries the shared audit log (F-15) via the Database service. It
// requires the audit.can-view permission (F-14). The log is append-only: past
// events are immutable (they are only ever pruned by age, by the API's
// retention schedule). Events are returned most recent first, filtered by
// actor, action, target kind, target id, pipeline, and a time range (all
// optional; an empty filter matches everything).
func (s *Server) listAudit(w http.ResponseWriter, r *http.Request) {
	if !s.requirePermission(w, r, authz.PermAuditView, authz.Resource{}) {
		return
	}
	query := r.URL.Query()
	req := &dbpb.ListAuditEventsRequest{}
	if value := query.Get("actor"); value != "" {
		req.Actor = value
	}
	if value := query.Get("action"); value != "" {
		req.Action = value
	}
	if value := query.Get("target_kind"); value != "" {
		req.TargetKind = value
	}
	if value := query.Get("target_id"); value != "" {
		req.TargetId = value
	}
	if value := query.Get("pipeline_id"); value != "" {
		if id, err := strconv.ParseInt(value, 10, 64); err == nil {
			req.PipelineId = id
		}
	}
	if value := query.Get("from"); value != "" {
		if t, err := time.Parse(time.RFC3339, value); err == nil {
			req.From = timestamppb.New(t)
		}
	}
	if value := query.Get("to"); value != "" {
		if t, err := time.Parse(time.RFC3339, value); err == nil {
			req.To = timestamppb.New(t)
		}
	}
	if value := query.Get("limit"); value != "" {
		if n, err := strconv.ParseInt(value, 10, 32); err == nil {
			req.Limit = int32(n)
		}
	}
	response, err := s.clients.Database.ListAuditEvents(r.Context(), req)
	if err != nil {
		grpcError(w, err)
		return
	}
	// Render the durable rows PARSE-FRIENDLY: old_value/new_value/details are
	// stored as self-contained strings (usually compact JSON documents); a
	// value that is itself a JSON DOCUMENT is NESTED as a native value (so
	// consumers query .new_value.username directly — no double-decoding),
	// while plain strings stay strings.
	rows := make([]auditRow, 0, len(response.GetEvents()))
	for _, ev := range response.GetEvents() {
		row := auditRow{
			Id:         ev.GetId(),
			Actor:      ev.GetActor(),
			ActorKind:  ev.GetActorKind(),
			Action:     ev.GetAction(),
			TargetKind: ev.GetTargetKind(),
			TargetId:   ev.GetTargetId(),
			TargetName: ev.GetTargetName(),
			PipelineId: ev.GetPipelineId(),
			RunId:      ev.GetRunId(),
			Outcome:    ev.GetOutcome(),
			SourceIp:   ev.GetSourceIp(),
			OldValue:   nestJSONDocument(ev.GetOldValue()),
			NewValue:   nestJSONDocument(ev.GetNewValue()),
			Details:    nestJSONDocument(ev.GetDetails()),
		}
		if ca := ev.GetCreatedAt(); ca != nil {
			row.CreatedAt = ca.AsTime().UTC().Format(time.RFC3339)
		}
		rows = append(rows, row)
	}
	writeJSON(w, http.StatusOK, rows)
}

// auditRow is the READ EDGE's rendering of a durable audit event: the proto's
// textual value columns are promoted to native JSON documents when they hold
// one (see nestJSONDocument), so the response is directly queryable.
type auditRow struct {
	Id         int64  `json:"id"`
	Actor      string `json:"actor"`
	ActorKind  string `json:"actor_kind,omitempty"`
	Action     string `json:"action"`
	TargetKind string `json:"target_kind,omitempty"`
	TargetId   string `json:"target_id,omitempty"`
	TargetName string `json:"target_name,omitempty"`
	PipelineId int64  `json:"pipeline_id,omitempty"`
	RunId      int64  `json:"run_id,omitempty"`
	Outcome    string `json:"outcome"`
	SourceIp   string `json:"source_ip,omitempty"`
	OldValue   any    `json:"old_value,omitempty"`
	NewValue   any    `json:"new_value,omitempty"`
	Details    any    `json:"details,omitempty"`
	CreatedAt  string `json:"created_at,omitempty"`
}

// nestJSONDocument promotes a stored value that is itself a JSON DOCUMENT
// (object/array) to a native value; plain strings and empty values pass
// through unchanged (scalar-valid JSON like "123" deliberately STAYS a
// string — only documents nest).
func nestJSONDocument(stored string) any {
	if stored == "" {
		return nil
	}
	var doc any
	if err := json.Unmarshal([]byte(stored), &doc); err == nil {
		switch doc.(type) {
		case map[string]any, []any:
			return doc
		}
	}
	return stored
}

// ---------------------------------------------------------------------------
// Username/password authentication (proxied to the IdP)
// ---------------------------------------------------------------------------

// adminRole is the role required to manage users and roles. A user with this
// role can list, create, update, and delete users (and change their roles).
const adminRole = "admin"

// requireUserPass reports whether username/password authentication is enabled
// (a userpass client is attached). When it is not, the endpoints respond 501.
func (s *Server) requireUserPass(w http.ResponseWriter) bool {
	if s.userpass == nil {
		httpError(w, http.StatusNotImplemented, "username/password authentication is not enabled")
		return false
	}
	return true
}

// userPassStatus maps an error from the IdP's userpass surface to an HTTP
// status: a userPassError is mapped from its gRPC status code, and any other
// error (a transport failure reaching the IdP) is a 502.
func userPassStatus(err error) int {
	if e, ok := err.(*userPassError); ok {
		switch e.code {
		case codes.Unauthenticated:
			return http.StatusUnauthorized
		case codes.NotFound:
			return http.StatusNotFound
		case codes.AlreadyExists:
			return http.StatusConflict
		case codes.FailedPrecondition:
			// The gRPC analogue of 409 (cf. F-28.2): a precondition
			// violated, e.g. refusing a password on a provisioned user
			// (F-28.3 channel lockdown).
			return http.StatusConflict
		case codes.PermissionDenied:
			// A DEFINITE refusal (F-28.3 sign-in enforcement: deactivated,
			// deprovisioned, or SSO-only) — not an infrastructure fault.
			return http.StatusForbidden
		case codes.InvalidArgument:
			return http.StatusBadRequest
		case codes.Unimplemented:
			return http.StatusNotImplemented
		}
		return http.StatusBadGateway
	}
	return http.StatusBadGateway
}

// userPassMessage unwraps a user-pass error to the IdP's own message (dropping
// the transport framing) so a definite refusal can be relayed verbatim.
func userPassMessage(err error) string {
	if e, ok := err.(*userPassError); ok && e.msg != "" {
		return e.msg
	}
	return err.Error()
}

// requireAdmin verifies the caller may manage users (used by the user
// management endpoints). When RBAC is enabled it requires the users.can-manage
// permission (F-14) — which the admin role grants, but a custom role could
// also grant. When RBAC is not enabled it falls back to requiring the admin
// role (the pre-F-14 behavior). It reports false (and writes the response)
// when the caller is not allowed.
func (s *Server) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	if s.rbacEnabled && s.authz != nil {
		return s.requirePermission(w, r, authz.PermUsersManage, authz.Resource{})
	}
	// RBAC is not enforced (authentication disabled): the caller acts as a
	// synthetic admin, consistent with requirePermission and the auth
	// middleware's passthrough. Requiring a user here would make user
	// management unreachable in a local run with authentication off (the
	// middleware attaches no user in that mode), so allow it through.
	if !s.rbacEnabled {
		return true
	}
	user := auth.UserFromContext(r.Context())
	if user.Subject == "" {
		httpError(w, http.StatusUnauthorized, "authentication required")
		return false
	}
	if !user.HasRole(adminRole) {
		httpError(w, http.StatusForbidden, "admin role required")
		return false
	}
	return true
}

// loginRequest is the body of POST /api/login: the user's username and
// password (F-28.4: the username is the unique login identifier).
type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// login is the unauthenticated entry point for username/password sign-in. It
// proxies the credentials to the IdP, which verifies them and mints an OIDC
// token for the user (stamped with the user's roles). The returned token is
// the same OIDC token the API verifies on every other request, so a client
// can present it as `Authorization: Bearer <access_token>`.
func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	if !s.requireUserPass(w) {
		return
	}
	var req loginRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	if req.Username == "" || req.Password == "" {
		httpError(w, http.StatusUnauthorized, "username and password are required")
		return
	}
	result, err := s.userpass.Login(r.Context(), req.Username, req.Password)
	if err != nil {
		// A failed login is audited too (F-15): the actor is the username
		// the caller presented, and the outcome is failure.
		s.recordAudit(r, audit.Event{
			Action:     audit.ActionLogin,
			TargetKind: audit.TargetLogin,
			TargetID:   req.Username,
			Outcome:    audit.OutcomeFailure,
			Actor:      req.Username,
			ActorKind:  audit.ActorKindUser,
		})
		if userPassStatus(err) == http.StatusUnauthorized {
			httpError(w, http.StatusUnauthorized, "invalid credentials")
			return
		}
		// Definite denials (F-28.3: deactivated / deprovisioned /
		// provisioned-SSO-only) carry distinct messages the user must see.
		if userPassStatus(err) == http.StatusForbidden {
			httpError(w, http.StatusForbidden, "%s", userPassMessage(err))
			return
		}
		httpError(w, userPassStatus(err), "login: %v", err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionLogin,
		TargetKind: audit.TargetLogin,
		TargetID:   result.Username,
		TargetName: result.Username,
		Outcome:    audit.OutcomeSuccess,
		Actor:      result.Username,
		ActorKind:  audit.ActorKindUser,
		Details:    auditJSON(map[string]any{"roles": result.Roles}),
	})
	writeJSON(w, http.StatusOK, result)
}

// refreshRequest is the body of POST /api/refresh: the refresh token to
// trade for a fresh access token.
type refreshRequest struct {
	RefreshToken string `json:"refresh_token"`
}

// refresh is the silent session renewal: it trades a refresh token for a
// fresh access token (and a rotated refresh token). Unauthenticated — the
// refresh token IS the credential.
func (s *Server) refresh(w http.ResponseWriter, r *http.Request) {
	if !s.requireUserPass(w) {
		return
	}
	var req refreshRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	if req.RefreshToken == "" {
		httpError(w, http.StatusBadRequest, "refresh_token is required")
		return
	}
	result, err := s.userpass.Refresh(r.Context(), req.RefreshToken)
	if err != nil {
		httpError(w, userPassStatus(err), "%s", userPassMessage(err))
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// registerRequest is the body of POST /api/register: the required fields to
// create a user (username, first/last, and a password) plus an optional
// email (F-28.4).
type registerRequest struct {
	Username  string `json:"username"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name"`
	Email     string `json:"email,omitempty"`
	Password  string `json:"password"`
}

// register is the unauthenticated entry point for creating a user. It proxies
// the request to the IdP, which hashes the password and stores the user. The
// first user ever registered is given the admin role (so a local run has a
// way in); later users get the default role.
func (s *Server) register(w http.ResponseWriter, r *http.Request) {
	if !s.requireUserPass(w) {
		return
	}
	var req registerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	if req.Username == "" || req.Password == "" {
		httpError(w, http.StatusBadRequest, "username and password are required")
		return
	}
	result, err := s.userpass.Register(r.Context(), RegisterRequest{
		Username:  req.Username,
		FirstName: req.FirstName,
		LastName:  req.LastName,
		Email:     req.Email,
		Password:  req.Password,
	})
	if err != nil {
		if userPassStatus(err) == http.StatusConflict {
			httpError(w, http.StatusConflict, "a user with that username already exists")
			return
		}
		httpError(w, userPassStatus(err), "register: %v", err)
		return
	}
	// The actor is the user being created (a register is an unauthenticated
	// entry point, so there is no caller identity to attribute it to).
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionRegister,
		TargetKind: audit.TargetUser,
		TargetID:   result.ID,
		TargetName: result.Username,
		Outcome:    audit.OutcomeSuccess,
		Actor:      result.Username,
		ActorKind:  audit.ActorKindUser,
		Details:    auditJSON(map[string]any{"roles": result.Roles}),
	})
	writeJSON(w, http.StatusCreated, result)
}

// listUsers returns registered users. It requires an authenticated admin
// caller. By default tombstoned (deprovisioned) users are omitted; the
// admin-only ?include_deleted=true view returns them flagged (F-28.3),
// exposing all four lifecycle states.
func (s *Server) listUsers(w http.ResponseWriter, r *http.Request) {
	if !s.requireUserPass(w) {
		return
	}
	if !s.requireAdmin(w, r) {
		return
	}
	includeDeleted := r.URL.Query().Get("include_deleted") == "true"
	users, err := s.userpass.ListUsers(r.Context(), includeDeleted)
	if err != nil {
		httpError(w, userPassStatus(err), "list users: %v", err)
		return
	}
	writeJSON(w, http.StatusOK, nonNil(users))
}

// createUser creates a user (profile, password, and roles). It requires an
// authenticated admin caller, and — unlike the unauthenticated register — it
// honours the supplied roles.
type createUserRequest struct {
	Username  string   `json:"username"`
	FirstName string   `json:"first_name"`
	LastName  string   `json:"last_name"`
	Email     string   `json:"email,omitempty"`
	Password  string   `json:"password"`
	Roles     []string `json:"roles,omitempty"`
}

func (s *Server) createUser(w http.ResponseWriter, r *http.Request) {
	if !s.requireUserPass(w) {
		return
	}
	if !s.requireAdmin(w, r) {
		return
	}
	var req createUserRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	if req.Username == "" || req.Password == "" {
		httpError(w, http.StatusBadRequest, "username and password are required")
		return
	}
	result, err := s.userpass.CreateUser(r.Context(), RegisterRequest{
		Username:  req.Username,
		FirstName: req.FirstName,
		LastName:  req.LastName,
		Email:     req.Email,
		Password:  req.Password,
		Roles:     req.Roles,
	})
	if err != nil {
		if userPassStatus(err) == http.StatusConflict {
			httpError(w, http.StatusConflict, "a user with that username already exists")
			return
		}
		httpError(w, userPassStatus(err), "create user: %v", err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionUserCreate,
		TargetKind: audit.TargetUser,
		TargetID:   result.ID,
		TargetName: result.Username,
		Outcome:    audit.OutcomeSuccess,
		NewValue:   auditJSON(map[string]any{"username": result.Username, "roles": result.Roles}),
	})
	writeJSON(w, http.StatusCreated, result)
}

// updateUser updates a user's profile and/or roles (and password when
// supplied). It requires an authenticated admin caller.
func (s *Server) updateUser(w http.ResponseWriter, r *http.Request) {
	if !s.requireUserPass(w) {
		return
	}
	if !s.requireAdmin(w, r) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "user id is required")
		return
	}
	var req UpdateUserRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	// Fetch the user's current profile BY ID (one row — never the whole
	// directory; the table is big and this is a hot admin path) so the audit
	// event can record what changed (old value vs new value, F-15) and the
	// restricted-write lock (below) can learn the user's provenance.
	// Tombstoned users are readable here (include_deleted) so the audit
	// OldValue stays informative; the update itself still refuses them. A
	// NotFound (the row vanished racing us) does not block the update — the
	// IdP 404s it; any OTHER fetch error aborts (the lock cannot be judged
	// without the row).
	var currentUser *dbpb.IDPUser
	oldValue := ""
	if s.clients.Database != nil {
		cur, err := s.clients.Database.GetIDPUser(r.Context(), &dbpb.GetIDPUserRequest{Id: id, IncludeDeleted: true})
		switch {
		case err == nil:
			currentUser = cur
			oldValue = auditJSON(map[string]any{"username": cur.GetUsername(), "roles": cur.GetRoles()})
		case status.Code(err) == codes.NotFound:
			// Vanished racing us: proceed; the IdP's update 404s it.
		default:
			grpcError(w, err)
			return
		}
	}
	// Restricted-write lock (F-28.4 Slice 4): a SCIM-managed user's identity
	// fields (username, names, email, password) are controlled by the
	// corporate directory — any touch is refused (409), DETECTED BY PRESENCE
	// (a non-empty field in the payload) rather than by value comparison, so
	// a VALUE-PRESERVING no-op still trips it. Roles-only payloads pass, and
	// DELETE is unaffected. JIT (provisioned, no externalId) and local users
	// remain fully editable.
	if currentUser != nil && currentUser.GetProvisioned() && currentUser.GetExternalId() != "" {
		if req.Username != "" || req.FirstName != "" || req.LastName != "" || req.Email != "" || req.Password != "" {
			httpError(w, http.StatusConflict,
				"identity fields of a SCIM-managed user are controlled by the identity provider; only roles may be edited here")
			return
		}
	}
	result, err := s.userpass.UpdateUser(r.Context(), id, req)
	if err != nil {
		if userPassStatus(err) == http.StatusNotFound {
			httpError(w, http.StatusNotFound, "user not found")
			return
		}
		if userPassStatus(err) == http.StatusConflict && req.Password != "" {
			// Write-side channel lockdown (F-28.3): a provisioned user's
			// password cannot be set administratively.
			httpError(w, http.StatusConflict, "cannot set a password on a provisioned user; it is managed by the identity provider")
			return
		}
		if userPassStatus(err) == http.StatusConflict && req.Username != "" && currentUser != nil && !strings.EqualFold(req.Username, currentUser.GetUsername()) {
			// A rename onto another live user's username (any casing).
			httpError(w, http.StatusConflict, "a user with that username already exists")
			return
		}
		httpError(w, userPassStatus(err), "update user: %v", err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionUserUpdate,
		TargetKind: audit.TargetUser,
		TargetID:   result.ID,
		TargetName: result.Username,
		Outcome:    audit.OutcomeSuccess,
		OldValue:   oldValue,
		NewValue:   auditJSON(map[string]any{"username": result.Username, "roles": result.Roles}),
	})
	writeJSON(w, http.StatusOK, result)
}

// deleteUser removes a user by ID. It requires an authenticated admin caller.
func (s *Server) deleteUser(w http.ResponseWriter, r *http.Request) {
	if !s.requireUserPass(w) {
		return
	}
	if !s.requireAdmin(w, r) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "user id is required")
		return
	}
	// Fetch the user's profile BY ID before deprovisioning it so the audit
	// event can record the user that was removed (F-15) — one row, not the
	// whole directory. A NotFound (vanished racing us) does not block the
	// delete; any other fetch error aborts.
	oldValue := ""
	if s.clients.Database != nil {
		cur, err := s.clients.Database.GetIDPUser(r.Context(), &dbpb.GetIDPUserRequest{Id: id, IncludeDeleted: true})
		switch {
		case err == nil:
			oldValue = auditJSON(map[string]any{"username": cur.GetUsername(), "roles": cur.GetRoles()})
		case status.Code(err) == codes.NotFound:
			// Gone already: proceed; the IdP's delete 404s it.
		default:
			grpcError(w, err)
			return
		}
	}
	if err := s.userpass.DeleteUser(r.Context(), id); err != nil {
		if userPassStatus(err) == http.StatusNotFound {
			httpError(w, http.StatusNotFound, "user not found")
			return
		}
		httpError(w, userPassStatus(err), "delete user: %v", err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionUserDelete,
		TargetKind: audit.TargetUser,
		TargetID:   strconv.FormatInt(id, 10),
		Outcome:    audit.OutcomeSuccess,
		OldValue:   oldValue,
		Details:    auditJSON(map[string]any{"kind": "deprovisioned"}),
	})
	writeJSON(w, http.StatusOK, map[string]string{"status": "deprovisioned"})
}

// ---------------------------------------------------------------------------
// API keys (F-25)
// ---------------------------------------------------------------------------

// requireAPIKey reports whether API-key authentication is enabled (an API-key
// client is attached). When it is not, the endpoints respond 501.
func (s *Server) requireAPIKey(w http.ResponseWriter) bool {
	if s.apikey == nil {
		httpError(w, http.StatusNotImplemented, "api key authentication is not enabled")
		return false
	}
	return true
}

// apiKeyStatus maps an error from the IdP's API-key surface to an HTTP status:
// an apiKeyError is mapped from its gRPC status code, and any other error (a
// transport failure reaching the IdP) is a 502.
func apiKeyStatus(err error) int {
	if e, ok := err.(*apiKeyError); ok {
		switch e.code {
		case codes.Unauthenticated:
			return http.StatusUnauthorized
		case codes.NotFound:
			return http.StatusNotFound
		case codes.InvalidArgument:
			return http.StatusBadRequest
		case codes.Unimplemented:
			return http.StatusNotImplemented
		}
		return http.StatusBadGateway
	}
	return http.StatusBadGateway
}

// apiKeyOwnerUsername resolves a key's owner id to the owner's username (so
// the UI can show who a key belongs to). It returns "" when the owner cannot
// be resolved (e.g. the user was deleted); a failure to resolve does not
// block the response.
func (s *Server) apiKeyOwnerUsername(ctx context.Context, ownerID string) string {
	if s.userpass == nil || ownerID == "" {
		return ""
	}
	users, err := s.userpass.ListUsers(ctx, true)
	if err != nil {
		return ""
	}
	for i := range users {
		if users[i].ID == ownerID {
			return users[i].Username
		}
	}
	return ""
}

// fillAPIKeyOwnerUsernames resolves each key's owner username (best-effort)
// so the UI can show who a key belongs to.
func (s *Server) fillAPIKeyOwnerUsernames(ctx context.Context, keys []APIKeyResult) {
	if s.userpass == nil {
		return
	}
	users, err := s.userpass.ListUsers(ctx, true)
	if err != nil {
		return
	}
	byID := make(map[int64]string, len(users))
	for i := range users {
		if uid, perr := parsePathID(users[i].ID); perr == nil {
			byID[uid] = users[i].Username
		}
	}
	for i := range keys {
		keys[i].OwnerUsername = byID[keys[i].OwnerID]
	}
}

// createAPIKeyRequest is the body of POST /api/api-keys: the key's metadata.
// owner_username is the user the key belongs to; when empty the caller's own
// account is used. An authenticated caller with the api-keys.can-manage
// permission (e.g. an admin) may create a key for another user.
type createAPIKeyRequest struct {
	OwnerUsername string `json:"owner_username"`
	Description   string `json:"description"`
	ExpiresIn     string `json:"expires_in,omitempty"`
	PipelineScope []uint `json:"pipeline_scope,omitempty"`
}

// createAPIKey creates an API key for the caller (or, when the caller has the
// api-keys.can-manage permission, for another user). The response returns the
// plaintext `cdrom-…` key exactly once; the stored record holds only its hash.
func (s *Server) createAPIKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireAPIKey(w) {
		return
	}
	var req createAPIKeyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	ownerUsername := req.OwnerUsername
	if ownerUsername == "" {
		ownerUsername = user.Username
	}
	if ownerUsername == "" {
		httpError(w, http.StatusBadRequest, "owner_username is required")
		return
	}
	// Creating a key requires the api-keys.can-manage permission (self-service,
	// granted to the built-in user role). Creating a key for another user
	// additionally requires the api-keys.can-manage-all permission — an
	// explicit grant the admin role carries by default — so a regular user can
	// only ever create keys for themselves.
	if !s.requirePermission(w, r, authz.PermAPIKeysManage, authz.Resource{}) {
		return
	}
	if ownerUsername != user.Username {
		if !s.requirePermission(w, r, authz.PermAPIKeysManageAll, authz.Resource{}) {
			return
		}
	}
	result, plaintext, err := s.apikey.CreateAPIKey(r.Context(), ownerUsername, req.Description, req.ExpiresIn, req.PipelineScope)
	if err != nil {
		httpError(w, apiKeyStatus(err), "create api key: %v", err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionAPIKeyCreate,
		TargetKind: audit.TargetAPIKey,
		TargetID:   strconv.FormatInt(result.ID, 10),
		TargetName: result.KeyPrefix,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  audit.ActorKindUser,
		NewValue:   auditJSON(map[string]any{"owner": ownerUsername, "description": req.Description, "prefix": result.KeyPrefix, "pipeline_scope": result.PipelineScope}),
	})
	// The plaintext key is returned exactly once (at creation and at each
	// rotation); it is never returned by list/get.
	writeJSON(w, http.StatusCreated, map[string]any{"key": result, "plaintext": plaintext})
}

// parsePathID parses a positive numeric id from a path segment (the
// proto3-int64 wire ids). Malformed or non-positive ids are InvalidArgument.
func parsePathID(raw string) (int64, error) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("invalid id %q", raw)
	}
	return id, nil
}

// parseUserIDClaim parses the numeric user id carried by a token's user_id
// claim (still a JSON string). Unparsable claims yield 0 (no owner match).
func parseUserIDClaim(raw string) int64 {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0
	}
	return id
}

// listAPIKeys returns the caller's own API keys. It requires the
// api-keys.can-manage permission (which the built-in user role grants for
// self-service). A caller can only ever see their own keys here; listing every
// key in the system is a separate, more privileged operation (listAllAPIKeys).
func (s *Server) listAPIKeys(w http.ResponseWriter, r *http.Request) {
	if !s.requireAPIKey(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermAPIKeysManage, authz.Resource{}) {
		return
	}
	user := auth.UserFromContext(r.Context())
	// Keys are OWNERSHIP-scoped by the user's NUMERIC ID (the key's
	// owner_id), hence UserID — not the username Subject (F-28.4).
	ownerID, perr := parsePathID(user.UserID)
	if perr != nil {
		httpError(w, http.StatusBadRequest, "caller has no numeric user id")
		return
	}
	keys, err := s.apikey.ListAPIKeys(r.Context(), ownerID)
	if err != nil {
		httpError(w, apiKeyStatus(err), "list api keys: %v", err)
		return
	}
	s.fillAPIKeyOwnerUsernames(r.Context(), keys)
	writeJSON(w, http.StatusOK, nonNil(keys))
}

// listAllAPIKeys returns every API key in the system. It requires the
// api-keys.can-list-all permission — a more privileged, platform-wide grant
// that the admin role carries — so a regular user (who can only ever see their
// own keys via listAPIKeys) cannot enumerate other users' keys.
func (s *Server) listAllAPIKeys(w http.ResponseWriter, r *http.Request) {
	if !s.requireAPIKey(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermAPIKeysListAll, authz.Resource{}) {
		return
	}
	keys, err := s.apikey.ListAPIKeys(r.Context(), 0)
	if err != nil {
		httpError(w, apiKeyStatus(err), "list all api keys: %v", err)
		return
	}
	s.fillAPIKeyOwnerUsernames(r.Context(), keys)
	writeJSON(w, http.StatusOK, nonNil(keys))
}

// callerCanManageAllAPIKeys reports whether the caller may manage every key in
// the system, as opposed to only their own. It requires the
// api-keys.can-manage-all permission — an explicit grant the admin role
// carries by default — so a regular user (who can only manage their own keys
// via api-keys.can-manage) cannot act on another user's keys. When
// authentication is disabled the caller acts as a synthetic admin and may
// manage every key.
func (s *Server) callerCanManageAllAPIKeys(r *http.Request) bool {
	if !s.rbacEnabled || s.authz == nil {
		// Authentication disabled: the caller acts as a synthetic admin.
		return true
	}
	principal := s.principalFromContext(r.Context())
	ok, err := s.authz.Check(r.Context(), principal, authz.PermAPIKeysManageAll, authz.Resource{})
	if err != nil {
		return false
	}
	return ok
}

// getAPIKey returns a single API key's metadata (never the plaintext or hash).
// A caller may fetch a key only if it is their own or they hold the
// api-keys.can-manage-all permission (which the admin role grants).
func (s *Server) getAPIKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireAPIKey(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermAPIKeysManage, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "api key id is required")
		return
	}
	result, err := s.apikey.GetAPIKey(r.Context(), id)
	if err != nil {
		httpError(w, apiKeyStatus(err), "get api key: %v", err)
		return
	}
	if !s.callerCanManageAllAPIKeys(r) && result.OwnerID != parseUserIDClaim(auth.UserFromContext(r.Context()).UserID) {
		httpError(w, http.StatusForbidden, "permission denied: not your api key")
		return
	}
	keys := []APIKeyResult{*result}
	s.fillAPIKeyOwnerUsernames(r.Context(), keys)
	writeJSON(w, http.StatusOK, keys[0])
}

// updateAPIKeyRequest is the body of PUT /api/api-keys/{id}: the key's new
// metadata. Only the fields present are changed (a "renew"); the key's secret
// is never changed. A field is applied only when it is present in the body:
// the pointer fields are nil when absent, so the decoder can tell "not
// provided" (leave unchanged) from "provided" (apply, even if empty).
type updateAPIKeyRequest struct {
	Description   *string `json:"description"`
	ExpiresIn     *string `json:"expires_in"`
	PipelineScope *[]uint `json:"pipeline_scope"`
}

// updateAPIKey edits a key's description, expiration, and/or pipeline scope
// without changing its secret (a "renew"); the same `cdrom-…` value keeps
// working. A caller may edit a key only if it is their own or they hold the
// api-keys.can-manage-all permission (which the admin role grants).
func (s *Server) updateAPIKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireAPIKey(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermAPIKeysManage, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "api key id is required")
		return
	}
	// A caller may edit only their own key unless they may manage every key
	// in the system (an admin).
	if !s.callerCanManageAllAPIKeys(r) {
		current, err := s.apikey.GetAPIKey(r.Context(), id)
		if err != nil {
			httpError(w, apiKeyStatus(err), "get api key: %v", err)
			return
		}
		if current.OwnerID != parseUserIDClaim(auth.UserFromContext(r.Context()).Subject) {
			httpError(w, http.StatusForbidden, "permission denied: not your api key")
			return
		}
	}
	var req updateAPIKeyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	// A field is applied only when it is present in the body (its pointer is
	// non-nil); a field whose pointer is nil is left unchanged.
	result, err := s.apikey.UpdateAPIKey(r.Context(), id, UpdateAPIKeyRequest{
		Description:    derefString(req.Description),
		HasDescription: req.Description != nil,
		ExpiresIn:      derefString(req.ExpiresIn),
		HasExpiresAt:   req.ExpiresIn != nil,
		PipelineScope:  derefUintSlice(req.PipelineScope),
		HasScope:       req.PipelineScope != nil,
	})
	if err != nil {
		httpError(w, apiKeyStatus(err), "update api key: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionAPIKeyUpdate,
		TargetKind: audit.TargetAPIKey,
		TargetID:   strconv.FormatInt(id, 10),
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  audit.ActorKindUser,
		NewValue:   auditJSON(map[string]any{"description": result.Description, "expires_at": result.ExpiresAt, "pipeline_scope": result.PipelineScope}),
	})
	writeJSON(w, http.StatusOK, result)
}

// derefString returns the value pointed to by p, or "" when p is nil.
func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// derefUintSlice returns the slice pointed to by p, or nil when p is nil.
func derefUintSlice(p *[]uint) []uint {
	if p == nil {
		return nil
	}
	return *p
}

// rotateAPIKey generates a brand-new `cdrom-…` secret for a key and returns it
// exactly once; the previous key stops working. A caller may rotate a key only
// if it is their own or they hold the api-keys.can-manage-all permission
// (which the admin role grants).
func (s *Server) rotateAPIKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireAPIKey(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermAPIKeysManage, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "api key id is required")
		return
	}
	if !s.callerCanManageAllAPIKeys(r) {
		current, err := s.apikey.GetAPIKey(r.Context(), id)
		if err != nil {
			httpError(w, apiKeyStatus(err), "get api key: %v", err)
			return
		}
		if current.OwnerID != parseUserIDClaim(auth.UserFromContext(r.Context()).Subject) {
			httpError(w, http.StatusForbidden, "permission denied: not your api key")
			return
		}
	}
	result, plaintext, err := s.apikey.RotateAPIKey(r.Context(), id)
	if err != nil {
		httpError(w, apiKeyStatus(err), "rotate api key: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionAPIKeyRotate,
		TargetKind: audit.TargetAPIKey,
		TargetID:   strconv.FormatInt(id, 10),
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  audit.ActorKindUser,
		NewValue:   auditJSON(map[string]any{"prefix": result.KeyPrefix}),
	})
	// The new plaintext key is returned exactly once; the previous key stops
	// working.
	writeJSON(w, http.StatusOK, map[string]any{"key": result, "plaintext": plaintext})
}

// deleteAPIKey removes a key by id. A caller may delete a key only if it is
// their own or they hold the api-keys.can-manage-all permission (which the
// admin role grants).
func (s *Server) deleteAPIKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireAPIKey(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermAPIKeysManage, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "api key id is required")
		return
	}
	if !s.callerCanManageAllAPIKeys(r) {
		current, err := s.apikey.GetAPIKey(r.Context(), id)
		if err != nil {
			httpError(w, apiKeyStatus(err), "get api key: %v", err)
			return
		}
		if current.OwnerID != parseUserIDClaim(auth.UserFromContext(r.Context()).Subject) {
			httpError(w, http.StatusForbidden, "permission denied: not your api key")
			return
		}
	}
	if err := s.apikey.DeleteAPIKey(r.Context(), id); err != nil {
		httpError(w, apiKeyStatus(err), "delete api key: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionAPIKeyDelete,
		TargetKind: audit.TargetAPIKey,
		TargetID:   strconv.FormatInt(id, 10),
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  audit.ActorKindUser,
	})
	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
}

// resetAPIKeyLockout clears a user's API-key lockout state. It requires the
// api-keys.can-manage permission (e.g. the admin role).
func (s *Server) resetAPIKeyLockout(w http.ResponseWriter, r *http.Request) {
	if !s.requireAPIKey(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermAPIKeysManage, authz.Resource{}) {
		return
	}
	var req struct {
		UserID int64 `json:"user_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	if req.UserID <= 0 {
		httpError(w, http.StatusBadRequest, "user_id is required")
		return
	}
	if err := s.apikey.ResetAPIKeyLockout(r.Context(), req.UserID); err != nil {
		httpError(w, apiKeyStatus(err), "reset api key lockout: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionAPIKeyResetLockout,
		TargetKind: audit.TargetAPIKey,
		TargetID:   strconv.FormatInt(req.UserID, 10),
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  audit.ActorKindUser,
	})
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

// ---------------------------------------------------------------------------
// Service accounts (F-26, proxied to the IdP)
// ---------------------------------------------------------------------------

// requireServiceAccount reports whether service-account authentication is
// enabled (a service-account client is attached). When it is not, the
// endpoints respond 501.
func (s *Server) requireServiceAccount(w http.ResponseWriter) bool {
	if s.serviceAccounts == nil {
		httpError(w, http.StatusNotImplemented, "service account authentication is not enabled")
		return false
	}
	return true
}

// serviceAccountStatus maps an error from the IdP's service-account surface to
// an HTTP status: a serviceAccountError is mapped from its gRPC status code,
// and any other error (a transport failure reaching the IdP) is a 502.
func serviceAccountStatus(err error) int {
	if e, ok := err.(*serviceAccountError); ok {
		switch e.code {
		case codes.Unauthenticated:
			return http.StatusUnauthorized
		case codes.NotFound:
			return http.StatusNotFound
		case codes.InvalidArgument:
			return http.StatusBadRequest
		case codes.AlreadyExists, codes.Aborted:
			return http.StatusConflict
		case codes.Unimplemented:
			return http.StatusNotImplemented
		}
		return http.StatusBadGateway
	}
	return http.StatusBadGateway
}

// serviceAccountRevision fetches an account's current revision (for the
// optimistic-concurrency guard on a mutation). It returns 0 when the account
// cannot be fetched (the mutation will then fail with a clear error).
func (s *Server) serviceAccountRevision(ctx context.Context, id int64) int64 {
	acc, err := s.serviceAccounts.GetServiceAccount(ctx, id)
	if err != nil {
		return 0
	}
	return acc.Revision
}

// serviceAccountActorKind returns the actor kind for an audit event: the
// caller's principal kind (a service account acting on another account is
// recorded as a service-account actor, a human user as a user actor).
func serviceAccountActorKind(user auth.User) string {
	if user.Kind == "service-account" {
		return audit.ActorKindServiceAccount
	}
	return audit.ActorKindUser
}

// createServiceAccountRequest is the body of POST /api/service-accounts: the
// account's identity and optional initial roles.
type createServiceAccountRequest struct {
	LoginName   string   `json:"login_name"`
	DisplayName string   `json:"display_name,omitempty"`
	Description string   `json:"description,omitempty"`
	Roles       []string `json:"roles,omitempty"`
}

// createServiceAccount creates a service account and its two freshly generated
// key slots (and binds its roles). The response returns both plaintext keys
// exactly once; the stored record holds only their salted hashes. Creating an
// account requires service-accounts.can-create; creating it with roles
// additionally requires service-accounts.can-assign-roles (and the F-14
// delegation rule for each role).
func (s *Server) createServiceAccount(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	var req createServiceAccountRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	if req.LoginName == "" {
		httpError(w, http.StatusBadRequest, "login_name is required")
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsCreate, authz.Resource{}) {
		return
	}
	// Creating with roles additionally requires the assignment permission and
	// the F-14 delegation rule for each role (a caller cannot grant a role it
	// does not hold with sufficient scope).
	if len(req.Roles) > 0 {
		if !s.requirePermission(w, r, authz.PermServiceAccountsAssign, authz.Resource{}) {
			return
		}
		if s.rbacEnabled && s.authz != nil {
			caller := s.principalFromContext(r.Context())
			for _, role := range req.Roles {
				ok, err := s.authz.CanGrantWithPermission(r.Context(), caller, role, authz.PermServiceAccountsAssign)
				if err != nil {
					httpError(w, http.StatusInternalServerError, "authorization: %v", err)
					return
				}
				if !ok {
					httpError(w, http.StatusForbidden, "cannot grant role %q: caller does not hold it with sufficient scope", role)
					return
				}
			}
		}
	}
	result, keys, err := s.serviceAccounts.CreateServiceAccount(r.Context(), req.LoginName, req.DisplayName, req.Description, req.Roles)
	if err != nil {
		httpError(w, serviceAccountStatus(err), "create service account: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionServiceAccountCreate,
		TargetKind: audit.TargetServiceAccount,
		TargetID:   strconv.FormatInt(result.ID, 10),
		TargetName: result.LoginName,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  serviceAccountActorKind(user),
		NewValue:   auditJSON(map[string]any{"login_name": result.LoginName, "roles": result.Roles}),
	})
	// The two plaintext keys are returned exactly once (at creation); they are
	// never returned by list/get. The response must not be cached.
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusCreated, map[string]any{"account": result, "keys": keys})
}

// listServiceAccounts returns service accounts (metadata only, never the
// plaintext or hash). Deleted accounts are excluded unless the caller passes
// ?include_deleted=true. It requires service-accounts.can-view.
func (s *Server) listServiceAccounts(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsView, authz.Resource{}) {
		return
	}
	includeDeleted := r.URL.Query().Get("include_deleted") == "true"
	accounts, err := s.serviceAccounts.ListServiceAccounts(r.Context(), includeDeleted)
	if err != nil {
		httpError(w, serviceAccountStatus(err), "list service accounts: %v", err)
		return
	}
	writeJSON(w, http.StatusOK, nonNil(accounts))
}

// getServiceAccount returns a single account's metadata and both slots'
// non-secret metadata (never the plaintext or hash). A deleted account is
// returned only when the caller passes ?include_deleted=true. It requires
// service-accounts.can-view.
func (s *Server) getServiceAccount(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsView, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "service account id is required")
		return
	}
	result, err := s.serviceAccounts.GetServiceAccount(r.Context(), id)
	if err != nil {
		httpError(w, serviceAccountStatus(err), "get service account: %v", err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// updateServiceAccountRequest is the body of PATCH /api/service-accounts/{id}:
// the account's new display name/description. Only the fields present are
// changed; a field whose pointer is nil is left unchanged. Protected fields
// (login name, roles, status, keys) cannot be changed here.
type updateServiceAccountRequest struct {
	DisplayName *string `json:"display_name"`
	Description *string `json:"description"`
}

// updateServiceAccount edits an account's display name/description (never its
// roles, status, or keys). It requires service-accounts.can-edit.
func (s *Server) updateServiceAccount(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsEdit, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "service account id is required")
		return
	}
	var req updateServiceAccountRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	result, err := s.serviceAccounts.UpdateServiceAccount(r.Context(), id, UpdateServiceAccountRequest{
		DisplayName:    derefString(req.DisplayName),
		HasDisplayName: req.DisplayName != nil,
		Description:    derefString(req.Description),
		HasDescription: req.Description != nil,
		Revision:       s.serviceAccountRevision(r.Context(), id),
	})
	if err != nil {
		httpError(w, serviceAccountStatus(err), "update service account: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionServiceAccountUpdate,
		TargetKind: audit.TargetServiceAccount,
		TargetID:   strconv.FormatInt(result.ID, 10),
		TargetName: result.LoginName,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  serviceAccountActorKind(user),
		NewValue:   auditJSON(map[string]any{"display_name": result.DisplayName, "description": result.Description}),
	})
	writeJSON(w, http.StatusOK, result)
}

// rotateServiceAccountKey generates a brand-new `cdrom-sa-…` secret for the
// selected slot (1 or 2) and returns it exactly once; the previous key stops
// working and the other slot is unchanged. It requires
// service-accounts.can-rotate-keys.
func (s *Server) rotateServiceAccountKey(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsRotate, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "service account id is required")
		return
	}
	slot, ok := parseServiceAccountSlot(r.PathValue("slot"))
	if !ok {
		httpError(w, http.StatusBadRequest, "slot must be 1 or 2")
		return
	}
	result, key, err := s.serviceAccounts.RotateServiceAccountKey(r.Context(), id, slot, s.serviceAccountRevision(r.Context(), id))
	if err != nil {
		httpError(w, serviceAccountStatus(err), "rotate service account key: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionServiceAccountRotate,
		TargetKind: audit.TargetServiceAccount,
		TargetID:   strconv.FormatInt(result.ID, 10),
		TargetName: result.LoginName,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  serviceAccountActorKind(user),
		NewValue:   auditJSON(map[string]any{"slot": slot}),
	})
	// The new plaintext key is returned exactly once; the previous key stops
	// working. The response must not be cached.
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"account": result, "key": key})
}

// disableServiceAccount temporarily disables an account (rejecting both keys
// while preserving the hashes and role bindings). It requires
// service-accounts.can-disable.
func (s *Server) disableServiceAccount(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsDisable, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "service account id is required")
		return
	}
	result, err := s.serviceAccounts.DisableServiceAccount(r.Context(), id, s.serviceAccountRevision(r.Context(), id))
	if err != nil {
		httpError(w, serviceAccountStatus(err), "disable service account: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionServiceAccountDisable,
		TargetKind: audit.TargetServiceAccount,
		TargetID:   strconv.FormatInt(result.ID, 10),
		TargetName: result.LoginName,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  serviceAccountActorKind(user),
	})
	writeJSON(w, http.StatusOK, result)
}

// enableServiceAccount re-enables a disabled, non-deleted account (restoring
// both keys with the same keys and current roles). It requires
// service-accounts.can-enable.
func (s *Server) enableServiceAccount(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsEnable, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "service account id is required")
		return
	}
	result, err := s.serviceAccounts.EnableServiceAccount(r.Context(), id, s.serviceAccountRevision(r.Context(), id))
	if err != nil {
		httpError(w, serviceAccountStatus(err), "enable service account: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionServiceAccountEnable,
		TargetKind: audit.TargetServiceAccount,
		TargetID:   strconv.FormatInt(result.ID, 10),
		TargetName: result.LoginName,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  serviceAccountActorKind(user),
	})
	writeJSON(w, http.StatusOK, result)
}

// assignServiceAccountRolesRequest is the body of POST
// /api/service-accounts/{id}/roles: the role names to bind to the account.
type assignServiceAccountRolesRequest struct {
	Roles []string `json:"roles"`
}

// assignServiceAccountRoles adds role bindings to an account. It requires
// service-accounts.can-assign-roles and the F-14 delegation rule for each role
// (a caller cannot grant a role it does not hold with sufficient scope).
func (s *Server) assignServiceAccountRoles(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsAssign, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "service account id is required")
		return
	}
	var req assignServiceAccountRolesRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	if len(req.Roles) == 0 {
		httpError(w, http.StatusBadRequest, "roles is required")
		return
	}
	// Delegation rule: the caller must hold each role being granted, with a
	// scope at least as wide as the one being granted (unscoped here).
	if s.rbacEnabled && s.authz != nil {
		caller := s.principalFromContext(r.Context())
		for _, role := range req.Roles {
			ok, err := s.authz.CanGrantWithPermission(r.Context(), caller, role, authz.PermServiceAccountsAssign)
			if err != nil {
				httpError(w, http.StatusInternalServerError, "authorization: %v", err)
				return
			}
			if !ok {
				httpError(w, http.StatusForbidden, "cannot grant role %q: caller does not hold it with sufficient scope", role)
				return
			}
		}
	}
	result, err := s.serviceAccounts.AssignServiceAccountRoles(r.Context(), id, req.Roles)
	if err != nil {
		httpError(w, serviceAccountStatus(err), "assign service account roles: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionServiceAccountAssignRole,
		TargetKind: audit.TargetServiceAccount,
		TargetID:   strconv.FormatInt(result.ID, 10),
		TargetName: result.LoginName,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  serviceAccountActorKind(user),
		NewValue:   auditJSON(map[string]any{"roles": req.Roles}),
	})
	s.publishRoleChange()
	writeJSON(w, http.StatusOK, result)
}

// removeServiceAccountRole removes a role binding from an account (by role
// name). It requires service-accounts.can-remove-roles.
func (s *Server) removeServiceAccountRole(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsRemove, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "service account id is required")
		return
	}
	role := r.PathValue("role")
	if role == "" {
		httpError(w, http.StatusBadRequest, "role is required")
		return
	}
	result, err := s.serviceAccounts.RemoveServiceAccountRole(r.Context(), id, role)
	if err != nil {
		httpError(w, serviceAccountStatus(err), "remove service account role: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionServiceAccountRemoveRole,
		TargetKind: audit.TargetServiceAccount,
		TargetID:   strconv.FormatInt(result.ID, 10),
		TargetName: result.LoginName,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  serviceAccountActorKind(user),
		OldValue:   auditJSON(map[string]any{"role": role}),
	})
	s.publishRoleChange()
	writeJSON(w, http.StatusOK, result)
}

// deleteServiceAccount permanently soft-deletes an account (tombstone + zeroed
// key slots). Repeated delete is idempotent. It requires
// service-accounts.can-delete.
func (s *Server) deleteServiceAccount(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsDelete, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "service account id is required")
		return
	}
	result, err := s.serviceAccounts.DeleteServiceAccount(r.Context(), id)
	if err != nil {
		httpError(w, serviceAccountStatus(err), "delete service account: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionServiceAccountDelete,
		TargetKind: audit.TargetServiceAccount,
		TargetID:   strconv.FormatInt(result.ID, 10),
		TargetName: result.LoginName,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  serviceAccountActorKind(user),
	})
	// 204 No Content after the tombstone and key clearing commit (the spec
	// requires no body on delete).
	w.WriteHeader(http.StatusNoContent)
}

// resetServiceAccountLockout clears an account's key lockout state. It requires
// service-accounts.can-disable (lockout is a form of disabling key access).
func (s *Server) resetServiceAccountLockout(w http.ResponseWriter, r *http.Request) {
	if !s.requireServiceAccount(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermServiceAccountsDisable, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "service account id is required")
		return
	}
	if err := s.serviceAccounts.ResetServiceAccountLockout(r.Context(), id); err != nil {
		httpError(w, serviceAccountStatus(err), "reset service account lockout: %v", err)
		return
	}
	user := auth.UserFromContext(r.Context())
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionServiceAccountResetLockout,
		TargetKind: audit.TargetServiceAccount,
		TargetID:   strconv.FormatInt(id, 10),
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  serviceAccountActorKind(user),
	})
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

// parseServiceAccountSlot parses a key slot from the path and reports whether
// it is a valid slot (1 or 2).
func parseServiceAccountSlot(value string) (int, bool) {
	slot, err := strconv.Atoi(value)
	if err != nil {
		return 0, false
	}
	if slot != 1 && slot != 2 {
		return 0, false
	}
	return slot, true
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// publish sends an event to the hub, if one is configured. A job status
// change frees or takes a concurrency slot (F-16), so it also refreshes the
// pending queue for the UI (best-effort and async, so a slow database never
// blocks the status event).
func (s *Server) publish(ev Event) {
	if s.hub == nil {
		return
	}
	s.hub.Publish(ev)
	if ev.Type == EventJobStatus && s.clients.Database != nil {
		go s.publishQueueRefresh()
	}
}

// publishQueueRefresh reads the current pending queue (F-16) and publishes it
// as a queue event. It is best-effort: a failure to read the queue is
// silently dropped (the UI resynchronizes from the snapshot on reconnect).
func (s *Server) publishQueueRefresh() {
	if s.hub == nil || s.clients.Database == nil {
		return
	}
	queue, err := s.clients.Database.GetQueueStatus(context.Background(), &dbpb.GetQueueStatusRequest{})
	if err != nil {
		return
	}
	s.hub.Publish(Event{Type: EventQueue, Queue: queue})
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	value := r.PathValue("id")
	jobID, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid job id %q", value)
		return 0, false
	}
	return jobID, true
}

func jobStatusFromName(name string) dbpb.JobStatus {
	switch name {
	case "pending":
		return dbpb.JobStatus_JOB_STATUS_PENDING
	case "running":
		return dbpb.JobStatus_JOB_STATUS_RUNNING
	case "succeeded":
		return dbpb.JobStatus_JOB_STATUS_SUCCEEDED
	case "failed":
		return dbpb.JobStatus_JOB_STATUS_FAILED
	case "cancelled":
		return dbpb.JobStatus_JOB_STATUS_CANCELLED
	case "timed_out":
		return dbpb.JobStatus_JOB_STATUS_TIMED_OUT
	case "skipped":
		return dbpb.JobStatus_JOB_STATUS_SKIPPED
	case "awaiting_approval":
		return dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL
	case "awaiting_proceed":
		return dbpb.JobStatus_JOB_STATUS_AWAITING_PROCEED
	case "parked":
		return dbpb.JobStatus_JOB_STATUS_PARKED
	default:
		return dbpb.JobStatus_JOB_STATUS_UNSPECIFIED
	}
}

// runStatusName maps a run status enum to the short name the UI uses.
func runStatusName(status dbpb.RunStatus) string {
	switch status {
	case dbpb.RunStatus_RUN_STATUS_PENDING:
		return "pending"
	case dbpb.RunStatus_RUN_STATUS_RUNNING:
		return "running"
	case dbpb.RunStatus_RUN_STATUS_SUCCEEDED:
		return "succeeded"
	case dbpb.RunStatus_RUN_STATUS_FAILED:
		return "failed"
	case dbpb.RunStatus_RUN_STATUS_CANCELLED:
		return "cancelled"
	case dbpb.RunStatus_RUN_STATUS_WAITING_GATE:
		return "waiting_gate"
	default:
		return "unknown"
	}
}

// nonNil returns a non-nil slice so that empty results marshal to [] rather
// than null in JSON responses.
func nonNil[T any](slice []T) []T {
	if slice == nil {
		return []T{}
	}
	return slice
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	// Disable HTML escaping: the default escapes &, <, > as \u0026 etc.,
	// which matters for values like SCIM keys (whose charset includes &).
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(value)
}

func httpError(w http.ResponseWriter, code int, format string, args ...any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": fmt.Sprintf(format, args...)})
}
