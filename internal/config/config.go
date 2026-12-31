package config

import (
	"encoding/base64"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"cdrom/internal/services/database"
)

// Default addresses of the cdrom services, used when the corresponding
// value is not set in a config file or environment variable.
const (
	DefaultDBAddress        = "127.0.0.1:7101"
	DefaultSchedulerAddress = "127.0.0.1:7102"
	DefaultArtifactsAddress = "127.0.0.1:7103"
	// DefaultAPIAddress is the gRPC address of the API service (the control
	// plane that agents, agents, and the scheduler dial).
	DefaultAPIAddress = "127.0.0.1:7105"
	// DefaultAPIHTTPAddress is the HTTP address the API binds for the UI.
	DefaultAPIHTTPAddress = "127.0.0.1:8080"
	// DefaultIdPAddress is the HTTP address the local OIDC identity provider
	// (cmd/idp) binds to (its OIDC surface: discovery, JWKS, /auth, /token).
	DefaultIdPAddress = "127.0.0.1:7104"
	// DefaultIdPGRPCAddress is the gRPC address the local OIDC identity
	// provider (cmd/idp) binds to for its API-only surface (job-token minting
	// and user management), which the API dials over mTLS.
	DefaultIdPGRPCAddress = "127.0.0.1:7106"
	// DefaultPipelineSourceAddress is the gRPC address the source-fetcher
	// service (cmd/pipelinesource, F-21.2) binds to, which the API dials to
	// fetch externally-sourced pipeline definitions.
	DefaultPipelineSourceAddress = "127.0.0.1:7107"
	// DefaultPipelineSourceRefreshInterval is the system-default steady-state
	// refresh cadence for externally-sourced pipelines (F-21.5.1): how often a
	// source is pulled when the pipeline's file declares no periodicRefresh
	// interval (or its override is denied by the admin gate).
	DefaultPipelineSourceRefreshInterval = 2 * time.Minute
	// DefaultPipelineSourceSyncTimeout bounds a single source sync (F-21.5.3):
	// generous for a cold git clone, tight against a blackholed origin — a
	// zombie sync must occupy its goroutine only for a bounded time.
	DefaultPipelineSourceSyncTimeout = 5 * time.Minute
)

// Config is the shared configuration for every cdrom binary.
type Config struct {
	// DBAddress is the gRPC address of the database service.
	DBAddress string
	// SchedulerAddress is the gRPC address of the scheduler service.
	SchedulerAddress string
	// ArtifactsAddress is the gRPC address of the artifacts service.
	ArtifactsAddress string
	// APIAddress is the gRPC address of the API service (the control plane
	// that agents, agents, and the scheduler dial).
	APIAddress string
	// APIHTTPAddress is the HTTP address the API binds for the UI.
	APIHTTPAddress string

	// ListenAddress is the address this binary's own server binds to (the
	// gRPC port for service servers, and the gRPC port for the API). Empty
	// means the binary must supply its own default.
	ListenAddress string

	// DB configures the storage backend (used by the database service).
	DB database.Config

	// ArtifactsRoot is the filesystem root for artifact storage (used by
	// the artifacts service).
	ArtifactsRoot string

	// ArtifactsStore selects the artifacts service's storage backend
	// (e.g. "filesystem", the default; "s3" and "azureblob" are reserved
	// for future built-in implementations). Only the artifacts service uses
	// it; other binaries ignore it.
	ArtifactsStore string

	// PipelineSourceAddress is the gRPC address of the source-fetcher service
	// (F-21.2). The API dials it to fetch externally-sourced pipeline
	// definitions. Only the api binary uses it; other binaries ignore it.
	PipelineSourceAddress string

	// PipelineSourceRepoCacheDir is the root of the source-fetcher's on-disk
	// git repository cache (F-21.2.3). Empty means the default: a
	// "repositories" directory under the OS temp directory. Only the
	// pipelinesource binary uses it; other binaries ignore it.
	PipelineSourceRepoCacheDir string

	// PipelineSourceFileRoot is the local-filesystem root the source-fetcher
	// resolves "file:" references against (F-21.2.4.3): a file is read from
	// <root><path>. Empty means the "file" kind is disabled. Only the
	// pipelinesource binary uses it; other binaries ignore it.
	PipelineSourceFileRoot string

	// PipelineSourceRefreshInterval is the system-default steady-state refresh
	// cadence for externally-sourced pipelines (F-21.5.1): the interval a
	// source is due on when the pipeline's file declares no periodicRefresh
	// interval (or its override is denied by the admin gate). Zero/negative
	// falls back to DefaultPipelineSourceRefreshInterval (2 minutes). Only the
	// api binary uses it; other binaries ignore it.
	PipelineSourceRefreshInterval time.Duration

	// PipelineSourceOverridesAllowed is the GLOBAL half of the admin gate
	// (F-21.5.1): whether a pipeline's file-declared periodicRefresh override
	// is honored AT ALL. When false, every pipeline falls back to the system
	// default cadence regardless of its file. Combined with the per-pipeline
	// flag (Pipeline.PeriodicRefreshOverridesAllowed), an override is honored
	// only when BOTH allow it. True by default. Only the api binary uses it;
	// other binaries ignore it.
	PipelineSourceOverridesAllowed bool

	// PipelineSourceMaxParallel caps the source-refresh loop's SIMULTANEOUS
	// in-flight syncs (F-21.5.3): zero (the default) means UNLIMITED — the
	// loop issues every due source at once (goroutines are cheap; the fetcher
	// is the shared choke point and self-regulates via its per-repo locks).
	// A positive value is an operator's throttle for constrained deployments:
	// a due source that cannot get a slot is deferred to the NEXT tick (not
	// blocked), so a saturated throttle delays rather than couples. Negative
	// values clamp to zero (unlimited). Only the api binary uses it; other
	// binaries ignore it.
	PipelineSourceMaxParallel int

	// PipelineSourceSyncTimeout bounds a single source sync (F-21.5.3): the
	// context handed to each sync (fetch + re-import). Zero/negative falls
	// back to DefaultPipelineSourceSyncTimeout (5 minutes). Only the api
	// binary uses it; other binaries ignore it.
	PipelineSourceSyncTimeout time.Duration

	// AgentName and AgentGroup identify an agent process. AgentName defaults
	// to the host name the agent runs on (see defaultAgentName). Set a
	// STABLE agent_name wherever the host name churns between restarts:
	// the agent's credential (F-30.3) is issued to the presenting name,
	// and the supervision channel's resume admission (F-30.4) lets a
	// worker reconnect only when its ticket names this agent.
	AgentName  string
	AgentGroup string

	// CredentialFile is the path of the agent's CREDENTIAL FILE (F-30.3):
	// the file holding the agent-credential JWT the agent presents on its
	// identity RPCs (register / heartbeat / watch / poll). The agent SOURCE
	// ITS TOKEN FROM THIS FILE — never from the environment (process-listing
	// exposure + inheritance into worker subprocesses, violating F-30.4) —
	// and REFUSES TO START with a diagnostic when the file is missing or
	// unparsable. Written atomically (dot-prefixed temp + rename, 0600) by
	// the operator/tooling via internal/credfile; the agent watches it and
	// adopts a rotated token live (F-30.3 S3). Only the agent binary uses it.
	CredentialFile string

	// IncarnationFile is the path of the agent's INCARNATION FILE (F-31 §4,
	// HA): the persistent identity token (uuid) that is the HOLDER of the
	// name's shared lease — the fleet-wide arbiter of name exclusivity. The
	// agent loads it at boot (minting once, persisting across restarts). Empty
	// = the default (beside the credential file, "<credfile>.incarnation").
	// Env: CDROM_AGENT_INCARNATION_FILE. Only the agent binary uses it.
	IncarnationFile string

	// AgentEnvironments are the environments an agent belongs to (F-17). An
	// agent may belong to several; jobs targeting an environment are dispatched
	// to the live agents registered for it.
	AgentEnvironments []string

	// AgentLabels are the agent's labels (F-29): a set of key/value pairs that
	// label the agent. An agent declares them at registration (configurable,
	// like its environments, F-17); a job dispatched to the agent merges them
	// into the job's execution's label set. They are set via the config file's
	// agent_labels or the CDROM_AGENT_LABELS env var (a comma-separated list of
	// key=value pairs).
	AgentLabels map[string]string

	// WorkerJobID is the job an ephemeral worker was spawned to execute.
	WorkerJobID string

	// WorkerBinary is the path to the WORKER EXECUTABLE the agent spawns per
	// job (F-30.4). Typically the sibling bin/worker. Empty = spawning
	// disabled (the agent acknowledges assignments but does not execute them
	// — a misconfiguration surfaced by a warning). Only the agent binary uses
	// it (worker_binary / CDROM_AGENT_WORKER_BINARY).
	WorkerBinary string

	// SupervisionBind is the address the agent's SUPERVISION CHANNEL listens
	// on (F-30.4 slice 2). Empty = the loopback default (127.0.0.1:0 — the
	// local-substrate posture: the channel is intra-host by construction).
	// A node-network agent (whose workers are Pods that cannot reach the
	// agent's localhost) sets this to a routable bind, e.g. ":7401" or
	// "<pod-ip>:7401" (supervision_bind / CDROM_SUPERVISION_BIND).
	SupervisionBind string
	// ShutdownGrace is the DRAIN horizon of the agent's graceful-stop
	// ordering (F-30.4 slice 3): on SIGTERM the agent first lets its live
	// children FINISH, up to this long; survivors are then interrupted,
	// given ShutdownKillGrace to react, and finally killed. Zero/negative
	// falls back to the defaults (30 s / 5 s).
	ShutdownGrace time.Duration
	// ShutdownKillGrace is the INTERRUPT horizon (post-drain, pre-kill).
	ShutdownKillGrace time.Duration

	// WorkerRoot is the base directory a WORKER creates its per-job staged
	// working area under (F-21.6 / F-30.4); empty means the OS temp dir. Set
	// via the config file's worker_root or the CDROM_WORKER_ROOT env var (the
	// agent passes it to the worker in the canonical env contract). Only the
	// worker binary consumes it.
	WorkerRoot string

	// WorkerName identifies an ephemeral worker process. It defaults to the
	// host name the worker runs on (see defaultWorkerName); it is reported
	// with the job's status so the API can record which target ran the job.
	WorkerName string

	// AgentRoot is the base directory a target creates its per-job STAGED
	// WORKING AREA under (F-21.6): downloads, extractions, and publish
	// assemblies land in <agent_root>/cdrom-stage-<random>. Empty (the
	// default) means the OS temp dir (os.TempDir). Point it at DISK-BACKED
	// storage in deployments: the target warns at startup when the effective
	// base resolves to a tmpfs mount (staged files then consume MEMORY and
	// can starve the host). Set via the config file's agent_root or the
	// CDROM_AGENT_ROOT env var. Only the agent and worker binaries use it.
	AgentRoot string

	// Approval configures the approval-gate behaviour shared by the execution
	// targets (F-13.1).
	Approval ApprovalConfig

	// TLS configures mutual TLS for gRPC communication between services.
	// When CAFile is set, all gRPC connections use mTLS; otherwise they
	// fall back to plaintext.
	TLS TLSConfig

	// Auth configures OIDC authentication for the UI-facing HTTP API and
	// the WebSocket endpoint. Disabled by default so a local run works with
	// no identity provider; enable it for deployments that need it.
	Auth AuthConfig

	// IdP configures the local OIDC identity provider (cmd/idp), which acts
	// as a JWT issuer for the API's OIDC authentication. It is only used by
	// the idp binary; other binaries ignore it.
	IdP IdPConfig

	// IdPGRPCAddress is the gRPC address of the IdP's API-only surface (job-
	// token minting and user management). The API dials it (over mTLS when TLS
	// is configured) to mint job tokens and to proxy the UI's username/password
	// requests. It is used by the api binary; other binaries ignore it.
	IdPGRPCAddress string

	// GRPCAuth configures job-token authentication on the API's gRPC surface
	// (the control plane that agents and agents talk to). When enabled, the
	// API verifies the job tokens it hands to execution targets (minted by the
	// IdP) on job-scoped calls. Disabled by default so a local run works with
	// no identity provider.
	GRPCAuth GRPCAuthConfig

	// AutoRenewAheadOfExpiry is the agent's renew-ahead window (F-30.2/F-30.3):
	// the agent renews its credential (self-service renew, F-30.2 S3) when the
	// row's deadline falls within this horizon. Zero/negative falls back to the
	// default (24 h). Only the agent binary uses it.
	AutoRenewAheadOfExpiry time.Duration

	// Secrets configures the secret store the API uses to encrypt and decrypt
	// pipeline secrets (F-12). The API is the only component that holds the
	// key: it encrypts a secret's plaintext when a pipeline is created or
	// updated, and decrypts the stored ciphertext when it hands a job to an
	// execution target. The database service stores the ciphertext opaquely
	// and never sees the key. Disabled by default (no key) so a local run
	// works without secrets; a pipeline that declares secrets requires the
	// key to be set.
	Secrets SecretsConfig

	// Audit configures the audit log (F-15): an append-only record of
	// significant actions (who did what to which resource, when, from where,
	// with what outcome, and what changed). The API records each audited
	// action both to a local audit log file (separate from the process's
	// default log) and to the shared audit log in the database (which the UI
	// queries via GET /api/audit). Only the API (and the scheduler, for
	// trigger-fired runs) records audit events; other binaries ignore this.
	Audit AuditConfig

	// Email configures the SMTP server the API uses to send notification
	// emails (F-18). The API is the only component that sends email: a
	// notification step handler on an execution target renders the step's
	// fields and calls the API's SendEmail RPC, which sends the message from
	// this server. When Host is empty no email server is configured and an
	// email step fails with a clear error. Only the API uses it; other
	// binaries ignore it.
	Email EmailConfig

	// Webhook configures the API's webhook notification settings (F-18): the
	// response timeout the API waits for a webhook's response (Timeout,
	// default 10s) and the maximum a step's per-request timeout can reach
	// (TimeoutMax). The API is the only component that sends webhooks: a
	// notification step handler on an execution target renders the step's
	// fields and calls the API's SendWebhook RPC, which performs the HTTP
	// request. Only the API uses it; other binaries ignore it.
	Webhook WebhookConfig

	// Rollback configures the API's restoration (rollback) guards (F-22): the
	// COOLDOWN spacing between two rollback-origin initiations of the same
	// pipeline (suppression of a flapping pipeline). Only the API uses it; other
	// binaries ignore it.
	Rollback RollbackConfig

	// Metrics configures the component's Prometheus metrics endpoint (F-20).
	// Every binary serves /metrics and /healthz on a dedicated metrics port
	// (separate from its service ports) so a deployment can firewall the
	// service ports and expose only the metrics port to a scraper. Enabled
	// defaults to true; when false the metrics listener is not started and
	// recording is a no-op. Addr, when set, is the metrics listen address;
	// when empty the component's default (one per component, 0.0.0.0 for
	// local dev) is used.
	Metrics MetricsConfig
}

// MetricsConfig configures the component's Prometheus metrics endpoint
// (F-20). Every binary serves /metrics and /healthz on a dedicated metrics
// port (separate from its service ports).
type MetricsConfig struct {
	// Enabled turns the metrics endpoint on. It defaults to true; when false
	// the metrics listener is not started and recording is a no-op.
	Enabled bool
	// Addr is the metrics listen address. When empty the component's default
	// (one per component, 127.0.0.1 for local development; see
	// metrics.DefaultMetricsAddr) is used.
	Addr string
}

// AuditConfig configures the audit log (F-15).
type AuditConfig struct {
	// File is the path of the current audit log file. It is separate from the
	// process's default log (CDROM_LOG_FILE). A value of "-" writes the audit
	// log to stdout instead of a file (no rotation). The default is
	// "audit.log".
	File string
	// Format is the audit log's record format: "json" (the default) or "text".
	Format string
	// Rotation is the file rotation interval: "hourly" or "daily" (the
	// default). The current file keeps the stable name File; on rotation the
	// file being closed is renamed with the day (daily) or day+hour (hourly)
	// appended. It is ignored when File is "-".
	Rotation string
	// Retention is the maximum age of audit entries kept in the database
	// before they are pruned (e.g. 90 * 24 * time.Hour). The default is 90
	// days. Zero means entries are never pruned by age.
	Retention time.Duration
	// PruneInterval is how often the database's audit log is pruned of entries
	// older than Retention. The default is 24 hours. Zero means no periodic
	// pruning.
	PruneInterval time.Duration
}

// EffectiveFile returns the configured audit log file path, or the default
// ("audit.log") when empty.
func (a AuditConfig) EffectiveFile() string {
	if a.File == "" {
		return "audit.log"
	}
	return a.File
}

// EffectiveFormat returns the configured audit log format, or "json" when
// empty.
func (a AuditConfig) EffectiveFormat() string {
	if a.Format == "" {
		return "json"
	}
	return a.Format
}

// EffectiveRotation returns the configured rotation interval, or "daily" when
// empty.
func (a AuditConfig) EffectiveRotation() string {
	if a.Rotation == "" {
		return "daily"
	}
	return a.Rotation
}

// EffectiveRetention returns the configured retention, or the default (90
// days) when zero.
func (a AuditConfig) EffectiveRetention() time.Duration {
	if a.Retention <= 0 {
		return 90 * 24 * time.Hour
	}
	return a.Retention
}

// EffectivePruneInterval returns the configured prune interval, or the default
// (24 hours) when zero.
func (a AuditConfig) EffectivePruneInterval() time.Duration {
	if a.PruneInterval <= 0 {
		return 24 * time.Hour
	}
	return a.PruneInterval
}

// Validate checks that the audit configuration is sane.
func (a AuditConfig) Validate() error {
	switch a.EffectiveFormat() {
	case "json", "text":
	default:
		return fmt.Errorf("audit: unknown format %q (want json or text)", a.Format)
	}
	switch a.EffectiveRotation() {
	case "hourly", "daily":
	default:
		return fmt.Errorf("audit: unknown rotation %q (want hourly or daily)", a.Rotation)
	}
	return nil
}

// EmailConfig configures the SMTP server the API uses to send notification
// emails (F-18). The API is the only component that sends email: a
// notification step handler on an execution target renders the step's fields
// and calls the API's SendEmail RPC, which sends the message from this server.
// A step names its recipients and content; the API supplies the sender (the
// default From, or a step's from override) and the SMTP server. When Host is
// empty no email server is configured and an email step fails with a clear
// error.
type EmailConfig struct {
	// Host is the SMTP server's host (e.g. "smtp.example.com"). Empty means
	// no email server is configured.
	Host string
	// Port is the SMTP server's port. Defaults to 587 when zero.
	Port int
	// Username, when set, authenticates to the SMTP server (plain auth).
	Username string
	// Password is the SMTP server's password (used with Username).
	Password string
	// From is the default sender address (the message's From header). A step's
	// `from` param, when set, overrides it for that message.
	From string
	// StartTLS, when set, selects whether the API upgrades the connection to
	// TLS via STARTTLS. When nil (the default) the API uses STARTTLS (true).
	// Set it to false for servers that require an implicit TLS connection
	// (port 465) or for plaintext local servers.
	StartTLS *bool
	// Insecure, when true, skips verification of the SMTP server's TLS
	// certificate (for self-signed servers).
	Insecure bool
}

// Configured reports whether an email server is configured (a host is set).
func (e EmailConfig) Configured() bool {
	return e.Host != ""
}

// EffectivePort returns the configured SMTP port, or the default (587) when
// zero.
func (e EmailConfig) EffectivePort() int {
	if e.Port <= 0 {
		return 587
	}
	return e.Port
}

// EffectiveStartTLS returns the configured STARTTLS setting, or the default
// (true) when StartTLS is nil. A pointer distinguishes "unset" (use the
// default) from an explicit false.
func (e EmailConfig) EffectiveStartTLS() bool {
	if e.StartTLS == nil {
		return true
	}
	return *e.StartTLS
}

// WebhookConfig configures the API's webhook notification settings (F-18):
// the response timeout the API waits for a webhook's response and the maximum
// a step's per-request timeout can reach. The API is the only component that
// sends webhooks: a notification step handler on an execution target renders
// the step's fields and calls the API's SendWebhook RPC, which performs the
// HTTP request within these bounds.
type WebhookConfig struct {
	// Timeout is the default response timeout the API waits for a webhook's
	// response. Defaults to 10s when zero. A step's `timeout` param, when set,
	// overrides it (clamped to TimeoutMax).
	Timeout time.Duration
	// TimeoutMax is the maximum a step's per-request `timeout` can reach.
	// Defaults to 60s when zero. A step's timeout is honored but clamped to
	// this value.
	TimeoutMax time.Duration
}

// defaultWebhookTimeout is the default webhook response timeout.
const defaultWebhookTimeout = 10 * time.Second

// defaultWebhookTimeoutMax is the default cap on a step's webhook timeout.
const defaultWebhookTimeoutMax = 60 * time.Second

// EffectiveTimeout returns the configured default webhook response timeout, or
// the default (10s) when zero.
func (w WebhookConfig) EffectiveTimeout() time.Duration {
	if w.Timeout <= 0 {
		return defaultWebhookTimeout
	}
	return w.Timeout
}

// EffectiveTimeoutMax returns the configured cap on a step's webhook timeout,
// or the default (60s) when zero.
func (w WebhookConfig) EffectiveTimeoutMax() time.Duration {
	if w.TimeoutMax <= 0 {
		return defaultWebhookTimeoutMax
	}
	return w.TimeoutMax
}

// RollbackConfig configures the API's restoration (rollback) guards (F-22).
type RollbackConfig struct {
	// Cooldown is the minimum SPACING between two rollback-origin initiations
	// of the same pipeline: a resumption started within Cooldown of the most
	// recent one is refused (suppressing a FLAPPING pipeline — a permanently-
	// broken environment that would otherwise bounce between the bad release
	// and its rollback endlessly). Derived, not stored: the API compares the
	// newest rollback-origin run's start time against now-COOLDOWN. Defaults
	// to 5m when zero.
	Cooldown time.Duration
}

// defaultRollbackCooldown is the default spacing between rollback-origin
// initiations of a pipeline.
const defaultRollbackCooldown = 5 * time.Minute

// EffectiveCooldown returns the configured rollback cooldown, or the default
// (5m) when zero.
func (r RollbackConfig) EffectiveCooldown() time.Duration {
	if r.Cooldown <= 0 {
		return defaultRollbackCooldown
	}
	return r.Cooldown
}

// AuthConfig configures OIDC authentication for the API's HTTP surface (the
// UI) and its WebSocket endpoint. When Enabled is false the API is open and
// no identity provider is required.
//
// Two kinds of OIDC providers may be configured: the built-in IdP
// (AuthConfig.IdP, the auth.idp section) and any number of EXTERNAL
// providers (AuthConfig.Providers, the auth.providers array). A presented
// token is accepted when ANY provider verifies it, and each provider
// carries its own issuer, client, audience, subject-claim, and role-claim
// mapping. The IdP provider is the anchor: it is the provider the API's
// /api/auth/oidc discovery document describes by default and the one
// username/password logins are stamped for.
type AuthConfig struct {
	// Enabled turns OIDC authentication on. When false (the default) the API
	// does not require authentication.
	Enabled bool
	// UserPassEnabled turns on username/password authentication (the API's
	// /api/login and /api/register endpoints, which proxy to the IdP). It is
	// enabled by default so a local development run can sign in with a
	// password without a full OIDC client; set it to false to disable the
	// password endpoints (e.g. when using an external identity provider).
	UserPassEnabled bool
	// IdP configures the built-in IdP as an OIDC provider (the auth.idp
	// section). Its name is fixed to "idp". Required when Enabled is true;
	// the legacy CDROM_AUTH_* environment variables fill it.
	IdP OIDCProviderConfig
	// Providers is the ordered list of EXTERNAL OIDC identity providers
	// (the auth.providers array). Configure via the config file only; the
	// legacy CDROM_AUTH_* environment variables fill IdP, not this list.
	Providers []OIDCProviderConfig
	// APIKey configures API-key authentication (F-25): long-lived credentials
	// that authenticate a user to the API in place of a JWT, presented as
	// `Authorization: Bearer <username>:<apikey>`. Enabled by default so a
	// local run can mint and use API keys without a full OIDC client; set it
	// to false to disable API-key authentication and the /api/api-keys
	// endpoints (they respond 501).
	APIKey APIKeyConfig
	// ServiceAccount configures service-account authentication (F-26):
	// non-human identities with two API-key slots, presented as
	// `Authorization: Bearer <login-name>:cdrom-sa-…`. Enabled by default so a
	// local run can create and use service accounts without a full OIDC client;
	// set it to false to disable service-account authentication and the
	// /api/service-accounts endpoints (they respond 501). The real logic (key
	// generation, salted hashing, verification, and lockout) lives in the IdP;
	// the API is a thin proxy.
	ServiceAccount ServiceAccountConfig
}

// OIDCProviderConfig configures ONE OIDC identity provider. AuthConfig
// carries one for the built-in IdP (auth.idp) plus an ordered list of
// external providers (auth.providers): a presented token is accepted when
// ANY provider verifies it, and each provider carries its own issuer,
// client, audience, subject-claim, and role-claim mapping — so a corporate
// IdP and the built-in IdP (or two realms) can coexist, each with its own
// claim dialect.
type OIDCProviderConfig struct {
	// Name identifies the provider (unique across AuthConfig.IdP and
	// AuthConfig.Providers). It keys the per-provider discovery document
	// (GET /api/auth/oidc?name=<name>) and is reported in diagnostics. The
	// IdP provider's name is fixed to "idp"; unnamed external entries get
	// "provider-<index>" from the loader.
	Name string
	// Issuer is the OIDC issuer URL (the identity provider's base URL, e.g.
	// https://accounts.example.com or a Keycloak realm URL). Required.
	Issuer string
	// ClientID is the OIDC client ID registered with the identity provider.
	// Required.
	ClientID string
	// ClientSecret is the client's secret (confidential clients only, e.g.
	// Azure Entra apps registered as web/confidential). Sent as
	// client_secret on the token requests; public clients (PKCE-only)
	// leave it empty. Optional.
	ClientSecret string
	// RedirectURL is the absolute URL the identity provider redirects back to
	// after the client completes the authorization flow. It is advertised in
	// the provider's discovery document so a client (the UI or the OpenAPI
	// viewer) knows where to send the IdP's redirect. Required.
	RedirectURL string
	// Scopes are the OIDC scopes to request. Defaults to openid profile
	// email (see EffectiveScopes).
	Scopes []string
	// TokenAudience is the audience the API accepts on the OAuth tokens it
	// verifies from this provider (the IdP stamps this on the tokens it
	// issues for the UI). When empty the API accepts the token's audience
	// as-is (the verifier checks it against ClientID). Optional.
	TokenAudience string
	// SubjectClaim is the TOKEN CLAIM NAME the API reads for the principal's
	// subject (F-28.4 Slice 3 — the admission gate's correlation key). Most
	// issuers stamp `sub`; a corporate IdP may use a different claim (e.g.
	// `preferred_username`). When empty the default `sub` is used. A missing
	// subject claim on a presented token is a DENIAL (the gate cannot
	// correlate the principal).
	SubjectClaim string
	// Roles configures JWT claim mapping for role-based access control
	// (F-14): a configurable claim (e.g. groups, roles, scope) is read from
	// a token from this provider and its values mapped to role names, so
	// group membership in an enterprise IdP drives Cdrom roles without
	// Cdrom's user directory knowing the user at all. When RoleClaim is
	// empty, claim mapping is disabled for this provider.
	Roles RolesConfig
	// UI configures how the provider presents itself on the sign-in page
	// (and in the Authentication admin view). Presentation only: it never
	// affects verification. See ProviderUIConfig.
	UI ProviderUIConfig
}

// ProviderUIConfig is the PRESENTATION metadata of one OIDC provider for
// the sign-in page (and the Authentication admin view). It is deployment
// config (env/config file), so operators brand each provider without a
// code change. All fields are optional: an unset ShowInUI defaults to
// true (see EffectiveShowInUI), and the login page falls back to the
// provider's name when DisplayName is empty.
type ProviderUIConfig struct {
	// DisplayName is the human-friendly label the sign-in page shows for
	// this provider (e.g. "Continue with Corporate SSO"). When empty the
	// login page falls back to the provider's Name.
	DisplayName string
	// Description is a short explanatory line shown under the provider's
	// sign-in button (e.g. "Use your @corp.example account"). Empty omits
	// the line.
	Description string
	// Icon is the provider's icon reference for the sign-in button. Either
	// a URL (http/https/data:) rendered as an <img>, or a Primer Octicon
	// name (e.g. "shield", "organization", "globe") rendered as an octicon.
	// Unknown names fall back to a generic key icon. Empty omits the icon.
	Icon string
	// ShowInUI controls whether the provider appears on the sign-in page.
	// Nil (unset) means shown. Set false to keep a provider verifiable
	// (tokens still authenticate) but hidden from the sign-in page — e.g.
	// a legacy provider kept for existing sessions only.
	ShowInUI *bool
	// AutoLogin, when true, makes the sign-in page redirect straight to
	// this provider's authorization endpoint instead of showing the choice
	// list (honored only when exactly one provider is flagged; multiple
	// flags fall back to the choice list). Implies ShowInUI.
	AutoLogin bool
}

// EffectiveShowInUI reports whether the provider appears on the sign-in
// page: true unless ShowInUI is explicitly false.
func (u ProviderUIConfig) EffectiveShowInUI() bool {
	return u.ShowInUI == nil || *u.ShowInUI
}

// EffectiveDisplayName returns the display label for the sign-in page:
// DisplayName when set, otherwise the provider's Name.
func (p OIDCProviderConfig) EffectiveDisplayName() string {
	if p.UI.DisplayName != "" {
		return p.UI.DisplayName
	}
	return p.Name
}

// AutoLoginProvider returns the provider flagged auto_login, or the zero
// value and false when none is flagged or more than one is (ambiguous —
// the login page shows the choice list instead).
func (a AuthConfig) AutoLoginProvider() (OIDCProviderConfig, bool) {
	var found OIDCProviderConfig
	count := 0
	for _, p := range a.AllProviders() {
		if p.UI.AutoLogin {
			found = p
			count++
		}
	}
	if count != 1 {
		return OIDCProviderConfig{}, false
	}
	return found, true
}

// AllProviders returns every configured OIDC provider in verification
// order: the built-in IdP provider first (when configured), then the
// external providers in config order.
func (a AuthConfig) AllProviders() []OIDCProviderConfig {
	var out []OIDCProviderConfig
	if a.IdP.Issuer != "" {
		out = append(out, a.IdP)
	}
	return append(out, a.Providers...)
}

// ProviderByName returns the provider with the given name, or the zero value
// and false when no provider carries it.
func (a AuthConfig) ProviderByName(name string) (OIDCProviderConfig, bool) {
	for _, p := range a.AllProviders() {
		if p.Name == name {
			return p, true
		}
	}
	return OIDCProviderConfig{}, false
}

// EffectiveScopes returns the configured scopes, or the defaults when none
// are set.
func (p OIDCProviderConfig) EffectiveScopes() []string {
	if len(p.Scopes) == 0 {
		return defaultAuthScopes
	}
	return p.Scopes
}

// Validate checks that the provider is complete.
func (p OIDCProviderConfig) Validate() error {
	label := p.Name
	if label == "" {
		label = "(unnamed)"
	}
	if p.Issuer == "" {
		return fmt.Errorf("auth: provider %q: issuer is required when auth is enabled", label)
	}
	if p.ClientID == "" {
		return fmt.Errorf("auth: provider %q: client_id is required when auth is enabled", label)
	}
	if p.RedirectURL == "" {
		return fmt.Errorf("auth: provider %q: redirect_url is required when auth is enabled", label)
	}
	return nil
}

// ServiceAccountConfig configures service-account authentication (F-26).
// Service accounts are non-human identities with two API-key slots that
// authenticate to the API in place of a JWT, presented as
// `Authorization: Bearer <login-name>:cdrom-sa-…`. The real logic (key
// generation, Argon2ID hashing, verification, and lockout) lives in the IdP;
// the API is a thin proxy. Each key is stored as an Argon2ID encoding of
// pepper ‖ key (the salt is embedded in the encoding), so a database leak does
// not reveal usable keys. The pepper is passed from the API to the IdP on each
// key operation (over the mTLS-protected gRPC channel). When the pepper is
// empty the API logs a security warning at startup (like the
// secrets-encryption-key warning).
type ServiceAccountConfig struct {
	// Enabled turns service-account authentication on. When false the API does
	// not accept `Bearer <login-name>:cdrom-sa-…` credentials and the
	// /api/service-accounts endpoints respond 501.
	Enabled bool
	// MaxFailures is the number of consecutive failed service-account key
	// attempts for an account that triggers a lockout of that account's key
	// access. A value of 0 disables the lockout (failed attempts are counted
	// but never lock an account out). It is separate from any human user's
	// lockout.
	MaxFailures int
	// LockoutDuration is how long a service-account key lockout lasts. A value
	// of 0 means the lockout is permanent (until an admin resets it).
	LockoutDuration time.Duration
	// Pepper is an optional secret PREPENDED to the KDF input of each key's
	// Argon2ID encoding. When empty the key is encoded without a pepper, and
	// the API logs a security warning at startup. It is passed from the API to
	// the IdP on each key operation.
	Pepper string
}

// APIKeyConfig configures API-key authentication (F-25). API keys are
// per-user, per-pipeline-scoped, expiring, revocable credentials that
// authenticate a user to the API in place of a JWT. The real logic (key
// generation, Argon2ID hashing, verification, and lockout) lives in the IdP;
// the API is a thin proxy. Each key is stored as an Argon2ID encoding of
// pepper ‖ key (the salt is embedded in the encoding), so a database leak does
// not reveal usable keys; the pepper is passed from the API to the IdP on each
// key operation (over the mTLS-protected gRPC channel).
type APIKeyConfig struct {
	// Enabled turns API-key authentication on. When false the API does not
	// accept `Bearer <username>:<apikey>` credentials and the /api/api-keys
	// endpoints respond 501.
	Enabled bool
	// MaxFailures is the number of consecutive failed API-key attempts for a
	// user that triggers a lockout of that user's API-key access. A value of
	// 0 disables the lockout (failed attempts are counted but never lock a
	// user out). It is separate from any password-attempt lockout.
	MaxFailures int
	// LockoutDuration is how long an API-key lockout lasts. A value of 0
	// means the lockout is permanent (until an admin resets it).
	LockoutDuration time.Duration
	// Pepper is an optional secret PREPENDED to the KDF input of the key's
	// Argon2ID encoding. When empty the key is encoded on its own. It is
	// passed from the API to the IdP on each key operation.
	Pepper string
}

// RolesConfig configures JWT claim mapping for role-based access control
// (F-14). It is deployment config (env/config file), so an enterprise points
// Cdrom at its IdP's group claim without per-group database rows; the mapping
// is static and reviewed with the rest of the config.
type RolesConfig struct {
	// RoleClaim is the name of the token claim to read for role mapping (e.g.
	// "groups", "roles", or "scope"). When empty, claim mapping is disabled
	// and only the token's roles claim (and stored bindings) drive roles.
	RoleClaim string
	// RoleMappings maps a claim value to a role name (e.g. "platform-ops" ->
	// "operator"). A claim value that is not in the mapping is ignored unless
	// RoleClaimAsNames is true.
	RoleMappings map[string]string
	// RoleClaimAsNames, when true, treats each value of the role claim as a
	// role name directly (in addition to any RoleMappings), so a claim value
	// that is itself a role name grants that role without a mapping entry.
	RoleClaimAsNames bool
}

// GRPCAuthConfig configures job-token authentication on the API's gRPC
// surface. The API mints a short-lived job token (via the IdP, over mTLS) for
// each job and hands it to the execution target; when enabled, the API
// verifies that token on job-scoped calls (ReportJobStatus, artifact access)
// so a target can only act on the job it was given. The token is also what a
// target presents to outside resources, and it can be exchanged (via the API)
// for a token with a different audience.
type GRPCAuthConfig struct {
	// Enabled turns job-token verification on. When false (the default) the
	// API's gRPC surface is open.
	Enabled bool
	// IdPAddress is the address of the IdP that mints job tokens (the API
	// dials it over mTLS to request tokens for dispatched jobs). The API's
	// TLS client certificate is how it authenticates to the IdP — the IdP
	// accepts job-token requests only from mTLS clients.
	IdPAddress string
	// Audiences are the audience values accepted on job tokens. A token is
	// valid for the API when its aud contains any of these.
	Audiences []string
	// ExchangedTokenLifetime is the default lifetime of an exchanged job token
	// (one a job requests for a different audience via the API's
	// ExchangeJobToken RPC). Unlike the main job token, an exchanged token is a
	// scoped credential for an outside resource and SHOULD expire. When zero the
	// API uses its default (15 minutes); a job may override it per request via
	// the request's expires_in.
	ExchangedTokenLifetime time.Duration
}

// defaultExchangedTokenLifetime is the lifetime of an exchanged job token when
// GRPCAuthConfig.ExchangedTokenLifetime is zero.
const defaultExchangedTokenLifetime = 15 * time.Minute

// EffectiveExchangedTokenLifetime returns the configured exchanged-token
// lifetime, or the default (15 minutes) when unset.
func (g GRPCAuthConfig) EffectiveExchangedTokenLifetime() time.Duration {
	if g.ExchangedTokenLifetime <= 0 {
		return defaultExchangedTokenLifetime
	}
	return g.ExchangedTokenLifetime
}

// Validate checks that the gRPC auth configuration is complete when enabled.
func (g GRPCAuthConfig) Validate() error {
	if !g.Enabled {
		return nil
	}
	if g.IdPAddress == "" {
		return fmt.Errorf("grpc_auth: idp_address is required when enabled")
	}
	if len(g.Audiences) == 0 {
		return fmt.Errorf("grpc_auth: audiences is required when enabled")
	}
	return nil
}

// SecretsConfig configures the secret store the API uses to encrypt and
// decrypt pipeline secrets (F-12). The API is the only component that holds
// the key: it encrypts a secret's plaintext when a pipeline is created or
// updated, and decrypts the stored ciphertext when it hands a job to an
// execution target. The database service stores the ciphertext opaquely and
// never sees the key.
//
// Kind selects the store backend (e.g. "aes", the built-in AES-256-GCM store;
// "vault" and "openbao" are reserved for future first-class backends). Key is
// the store's key material: for the built-in AES store it is a base64-encoded
// 32-byte AES-256 key. When Key is empty the built-in AES store falls back to
// an all-zero key, so secrets can be exercised in test / local-dev scenarios
// without a real key (the zero key provides no real security).
type SecretsConfig struct {
	// Kind selects the secret store backend (case-insensitive). Empty means
	// the built-in "aes" store.
	Kind string
	// Key is the store's key material. For the built-in AES store it is a
	// base64-encoded 32-byte AES-256 key. Empty makes the built-in store fall
	// back to an all-zero key (test / local-dev convenience).
	Key string
}

// EffectiveKind returns the configured store kind, or the built-in "aes" kind
// when Kind is empty.
func (s SecretsConfig) EffectiveKind() string {
	if s.Kind == "" {
		return "aes"
	}
	return s.Kind
}

// Validate checks that the secrets configuration is sane. An empty key is
// allowed (the built-in store falls back to an all-zero key); a set key must
// be valid base64 that decodes to a 32-byte AES-256 key (for the built-in
// store).
func (s SecretsConfig) Validate() error {
	if s.Key == "" {
		return nil
	}
	key, err := base64.StdEncoding.DecodeString(s.Key)
	if err != nil {
		return fmt.Errorf("secrets: key is not valid base64: %w", err)
	}
	if len(key) != 32 {
		return fmt.Errorf("secrets: key must decode to 32 bytes (AES-256), got %d", len(key))
	}
	return nil
}

// IdPConfig configures the local OIDC identity provider (cmd/idp). The IdP
// issues signed JWTs (ID tokens) for the API's OIDC authentication and
// automatically rotates its RSA signing key: a new key is generated when the
// current one is within RotateBefore of its expiry, and the JWKS always
// serves the current key plus any not-yet-expired predecessors so clients can
// keep verifying tokens signed with an older key during the overlap window.
type IdPConfig struct {
	// Issuer is the OIDC issuer identifier advertised in the discovery
	// document and the iss claim of issued tokens. It should be the base URL
	// clients use to reach the IdP (e.g. http://127.0.0.1:7104).
	Issuer string
	// KeyLifetime is how long a signing key is valid for.
	KeyLifetime time.Duration
	// RotateBefore is how long before a key's expiry a new key is generated
	// (the rotation lead time). The JWKS serves both keys during the overlap.
	RotateBefore time.Duration
	// TokenLifetime is how long issued ID tokens are valid for.
	TokenLifetime time.Duration
	// RefreshTokenLifetime is how long a refresh token stays valid for
	// (the UI trades it for fresh access tokens). Zero resolves to the
	// 7-day default via EffectiveRefreshTokenLifetime.
	RefreshTokenLifetime time.Duration
	// CheckInterval is how often the IdP checks whether the current key needs
	// rotating.
	CheckInterval time.Duration
	// Audiences are the audience values the IdP stamps on job tokens it mints
	// (e.g. the API's audience plus any outside resources a job may call).
	// A job may also request a token for a specific audience via the API's
	// ExchangeJobToken RPC; the IdP stamps whatever audience the API asks for.
	Audiences []string
	// AgentCredentialTTL is the deadline horizon for ISSUE and RENEW of agent
	// credentials (F-30.2): a row's expires_at is set to now + this value.
	// Zero (unset) resolves to the 30-day default via
	// EffectiveAgentCredentialTTL. The JWT's exp claim is a generous
	// placeholder nobody enforces — the ROW's deadline is the real one.
	AgentCredentialTTL time.Duration
	// GRPCAddress is the address the IdP's gRPC server (its API-only surface:
	// job-token minting and user management) binds to. The API dials it over
	// mTLS. Empty means the IdP uses DefaultIdPGRPCAddress.
	GRPCAddress string
	// PasswordPepper is an optional secret PREPENDed to the input of the
	// Argon2ID KDF that protects user PASSWORDS (F-24). Like the API-key and
	// service-account peppers it is held out of the database; when empty the
	// IdP logs a security warning at startup and passwords are hashed without
	// a pepper.
	PasswordPepper string
	// ScimKeysPepper is the optional secret PREPENDed to the input of the
	// Argon2ID KDF protecting SCIM API keys (F-28.2). It is held out of the
	// database; when empty (while the SCIM surface is enabled) the IdP logs a
	// security warning at startup.
	ScimKeysPepper string
	// Scim configures the SCIM 2.0 user-provisioning surface (F-28.1). When
	// Enabled is false (the default) the IdP serves no /scim/v2 routes.
	Scim ScimConfig
	// BreakGlassEnabled turns on the break-glass escape hatch (F-28.3): the
	// mTLS-guarded POST /emergency/break-glass route on the IdP's HTTP
	// listener that coins an ephemeral random-identity admin. DEFAULT TRUE —
	// the hatch is the guarantee that an operator can get back in when
	// SSO/SCIM is the broken link; deployments with a trusted alternative
	// recovery may disable it.
	BreakGlassEnabled bool
	// BreakGlassDefaultTTL is the TEMPORAL password's lifetime when a
	// break-glass invocation does not supply ttl_seconds (F-28.3). Zero
	// (unset) resolves to the 24-hour default via EffectiveBreakGlassDefaultTTL.
	BreakGlassDefaultTTL time.Duration
	// BreakGlassMaxTTL is the CEILING on a break-glass temporal password's
	// lifetime (F-28.3): a request's ttl_seconds is clamped to it. Zero
	// (unset) resolves to the 7-day default via EffectiveBreakGlassMaxTTL.
	BreakGlassMaxTTL time.Duration
	// BreakGlassLiveCap bounds the POOL of LIVE (unexpired) break-glass
	// admins (F-28.3, borrowing the F-28.2 key-pool shape): coinage beyond it
	// is refused with 429 until some expire. Zero (unset) resolves to the
	// default of 3 via EffectiveBreakGlassLiveCap.
	BreakGlassLiveCap int
	// LocalLoginEnabled governs username/password sign-in (F-28.4 Slice 4).
	// True (the default): standing users and break-glass holders sign in via
	// /api/login and /api/register is open. False: SSO-ONLY — the IdP refuses
	// STANDING logins and registration, admitting only TEMPORAL (break-glass)
	// logins. A calm mode switch, not an alarm: disabling it declares "SSO is
	// the only door" (break-glass remains the guaranteed back-door).
	LocalLoginEnabled bool
}

// DefaultBreakGlassEnabled is the break-glass hatch's default ON state
// (F-28.3): the escape hatch is assumed present unless explicitly disabled.
const DefaultBreakGlassEnabled = true

// DefaultBreakGlassTTL is the default temporal-password lifetime (F-28.3).
const DefaultBreakGlassTTL = 24 * time.Hour

// MaxBreakGlassTTL is the default ceiling on a temporal-password lifetime
// (F-28.3).
const MaxBreakGlassTTL = 7 * 24 * time.Hour

// DefaultBreakGlassLiveCap is the default bound on live break-glass admins
// (F-28.3).
const DefaultBreakGlassLiveCap = 3

// DefaultLocalLoginEnabled is the local-login switch's default ON state
// (F-28.4 Slice 4): username/password sign-in is permitted unless explicitly
// disabled (disabled = SSO-only mode; break-glass temporal logins are always
// admitted).
const DefaultLocalLoginEnabled = true

// EffectiveBreakGlassDefaultTTL resolves the default temporal-password
// lifetime (zero/negative -> the 24-hour default).
func (c IdPConfig) EffectiveBreakGlassDefaultTTL() time.Duration {
	if c.BreakGlassDefaultTTL <= 0 {
		return DefaultBreakGlassTTL
	}
	return c.BreakGlassDefaultTTL
}

// EffectiveBreakGlassMaxTTL resolves the temporal-password lifetime ceiling
// (zero/negative -> the 7-day default).
func (c IdPConfig) EffectiveBreakGlassMaxTTL() time.Duration {
	if c.BreakGlassMaxTTL <= 0 {
		return MaxBreakGlassTTL
	}
	return c.BreakGlassMaxTTL
}

// EffectiveBreakGlassLiveCap resolves the live-pool bound (<=0 -> the default
// of 3).
func (c IdPConfig) EffectiveBreakGlassLiveCap() int {
	if c.BreakGlassLiveCap <= 0 {
		return DefaultBreakGlassLiveCap
	}
	return c.BreakGlassLiveCap
}

// ScimConfig configures the SCIM 2.0 (RFC 7643/7644) service-provider
// surface on the IdP's HTTP server (F-28.1). An external identity provider
// (Azure AD / Entra ID, Okta, ...) points its SCIM connector at this
// surface to provision, update, and deprovision Cdrom users and groups.
type ScimConfig struct {
	// Enabled turns the SCIM surface on. When false (the default) no /
	// scim/v2 routes are mounted and every such path 404s.
	Enabled bool
	// PublicBase is the BASE URL (origin [+ path prefix]) under which the
	// SCIM surface is announced to the outside world — meta.location,
	// changeInfo.location, and (later) Location headers. Leave EMPTY to
	// derive it per request from the Host/X-Forwarded-Proto headers (works
	// behind transparent reverse proxies); SET IT when the IdP is exposed
	// under a different origin/path than it receives requests on (prefix-
	// stripping proxies, internal vs. external DNS, pinned branding). Must
	// be an absolute http(s):// URL when set.
	PublicBase string
	// GroupRoleMappings maps a SCIM group display name to an F-14 role name,
	// so corporate group membership drives Cdrom authorization (applied by
	// F-28.5).
	GroupRoleMappings map[string]string
	// MaxPageSize caps the page sizes the SCIM surface advertises and
	// honors (published as maxResults in ServiceProviderConfig). Zero or
	// negative falls back to DefaultSCIMMaxPageSize; values above
	// SCIMHardCapMaxPageSize are clamped to the hard cap (defense against
	// oversized-response abuse).
	MaxPageSize int

	// MemoTTL is the hot-path memo cadence of the SCIM caller-authentication
	// guard (F-28.2): presentations older than MemoTTL re-validate against a
	// freshly pulled credential bundle, so revoked/expired keys lose effect
	// after at most one interval. Zero (unset) resolves to the 1-second
	// default via EffectiveMemoTTL.
	MemoTTL time.Duration
}

// EffectiveMemoTTL resolves the SCIM guard memo cadence (zero/negative ->
// the 1-second default).
func (c ScimConfig) EffectiveMemoTTL() time.Duration {
	if c.MemoTTL <= 0 {
		return time.Second
	}
	return c.MemoTTL
}

// SCIMBasePath is the FIXED URL path the SCIM surface is mounted under on
// the IdP's HTTP server (F-28.1). It is intentionally not configurable:
// the mount is a flat literal so the mux patterns stay native and the
// surface's location is predictable; where the WORLD believes the surface
// lives (proxies, external DNS) is expressed by ScimConfig.PublicBase
// instead.
const SCIMBasePath = "/scim/v2"

// DefaultSCIMMaxPageSize is the default largest page size the SCIM surface
// advertises and honors (F-28.1). RFC 7644 imposes no universal ceiling —
// providers define their own — so this is a sensible default, tunable up to
// SCIMHardCapMaxPageSize via idp.scim.max_page_size.
const DefaultSCIMMaxPageSize = 100

// SCIMHardCapMaxPageSize is the immovable ceiling on the configured SCIM
// page bound: a defensive cap bounding worst-case response size, not an RFC
// mandate. Values above it are clamped to it.
const SCIMHardCapMaxPageSize = 10000

// EffectiveMaxPageSize returns the page bound the SCIM surface advertises
// and enforces: the configured MaxPageSize when positive, capped at
// SCIMHardCapMaxPageSize, falling back to DefaultSCIMMaxPageSize when unset.
func (c ScimConfig) EffectiveMaxPageSize() int {
	if c.MaxPageSize <= 0 {
		return DefaultSCIMMaxPageSize
	}
	if c.MaxPageSize > SCIMHardCapMaxPageSize {
		return SCIMHardCapMaxPageSize
	}
	return c.MaxPageSize
}

// NormalizePublicBase strips the trailing slash from a configured public
// base URL ("https://idp.corp/ext/" → "https://idp.corp/ext") so concatenation
// with resource-relative paths is uniform. Returns "" for empty input.
func (c ScimConfig) NormalizePublicBase() string {
	return strings.TrimRight(c.PublicBase, "/")
}

// ValidatePublicBase checks that a NON-EMPTY PublicBase is an absolute
// http(s):// URL (relative fragments are meaningless announcements). Called
// from IdPConfig.Validate; an empty value is legal (request-derived).
// IsAbs() is NOT adequate here: it passes any scheme (mailto:, ldap:, ws:)
// and opaque/hostless forms, but the value is concatenated into announced
// URLs — only an http(s) origin is sound. Query strings and fragments are
// likewise forbidden: the base is glued to resource paths, so "?…" or "#"
// would swallow the glue and produce corrupted announcements.
func (c ScimConfig) ValidatePublicBase() error {
	if c.PublicBase == "" {
		return nil
	}
	u, err := url.Parse(c.PublicBase)
	if err != nil {
		return fmt.Errorf("idp.scim.public_base: invalid URL %q: %w", c.PublicBase, err)
	}
	if !(u.Scheme == "http" || u.Scheme == "https") || u.Host == "" {
		return fmt.Errorf("idp.scim.public_base: must be an absolute http(s):// URL, got %q", c.PublicBase)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("idp.scim.public_base: must not include a query string or fragment, got %q", c.PublicBase)
	}
	return nil
}

// defaultIdPIssuer is the issuer advertised when IdPConfig.Issuer is empty.
const defaultIdPIssuer = "http://127.0.0.1:7104"

// EffectiveIssuer returns the configured issuer or the default.
func (c IdPConfig) EffectiveIssuer() string {
	if c.Issuer == "" {
		return defaultIdPIssuer
	}
	return c.Issuer
}

// defaultAgentCredentialTTL is the agent-credential deadline horizon when
// IdPConfig.AgentCredentialTTL is unset (F-30.2).
const defaultAgentCredentialTTL = 30 * 24 * time.Hour

// EffectiveAgentCredentialTTL returns the configured agent-credential TTL or
// the default.
func (c IdPConfig) EffectiveAgentCredentialTTL() time.Duration {
	if c.AgentCredentialTTL <= 0 {
		return defaultAgentCredentialTTL
	}
	return c.AgentCredentialTTL
}

// defaultRefreshTokenLifetime is the refresh-token horizon when
// IdPConfig.RefreshTokenLifetime is unset.
const defaultRefreshTokenLifetime = 7 * 24 * time.Hour

// EffectiveRefreshTokenLifetime returns the configured refresh-token TTL or
// the default.
func (c IdPConfig) EffectiveRefreshTokenLifetime() time.Duration {
	if c.RefreshTokenLifetime <= 0 {
		return defaultRefreshTokenLifetime
	}
	return c.RefreshTokenLifetime
}

// Validate checks that the IdP configuration is sane. It is only enforced for
// the idp binary; the values are optional and fall back to defaults.
func (c IdPConfig) Validate() error {
	if c.KeyLifetime <= 0 {
		return fmt.Errorf("idp: key_lifetime must be positive")
	}
	if c.RotateBefore < 0 {
		return fmt.Errorf("idp: rotate_before must not be negative")
	}
	if c.RotateBefore >= c.KeyLifetime {
		return fmt.Errorf("idp: rotate_before must be less than key_lifetime")
	}
	if c.TokenLifetime <= 0 {
		return fmt.Errorf("idp: token_lifetime must be positive")
	}
	if c.RefreshTokenLifetime < 0 {
		return fmt.Errorf("idp: refresh_token_lifetime must not be negative")
	}
	if c.CheckInterval <= 0 {
		return fmt.Errorf("idp: check_interval must be positive")
	}
	if err := c.Scim.ValidatePublicBase(); err != nil {
		return err
	}
	return nil
}

// defaultAuthScopes are requested when a provider's Scopes is empty.
var defaultAuthScopes = []string{"openid", "profile", "email"}

// Validate checks that the auth configuration is complete when enabled:
// the built-in IdP provider (auth.idp) must be complete, and every external
// provider must be complete with a unique name (none may shadow "idp").
func (a AuthConfig) Validate() error {
	if !a.Enabled {
		return nil
	}
	if a.IdP.Issuer == "" {
		return fmt.Errorf("auth: idp.issuer is required when auth is enabled")
	}
	if a.IdP.ClientID == "" {
		return fmt.Errorf("auth: idp.client_id is required when auth is enabled")
	}
	if a.IdP.RedirectURL == "" {
		return fmt.Errorf("auth: idp.redirect_url is required when auth is enabled")
	}
	seen := map[string]bool{"idp": true}
	for i, p := range a.Providers {
		if p.Name == "" {
			return fmt.Errorf("auth: provider %d: name is required", i)
		}
		if seen[p.Name] {
			return fmt.Errorf("auth: duplicate provider name %q", p.Name)
		}
		seen[p.Name] = true
		if err := p.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// TLSConfig holds the certificate paths used for mutual TLS between
// services. Every service (server and client) loads the same CA, and each
// process presents its own certificate and key signed by that CA.
type TLSConfig struct {
	// CAFile is the path to the CA certificate used to verify peers. When
	// empty, gRPC communication is plaintext.
	CAFile string
	// CertFile is the path to this process's TLS certificate.
	CertFile string
	// KeyFile is the path to this process's TLS private key.
	KeyFile string
}

// Enabled reports whether mTLS is configured (a CA certificate is set).
func (t TLSConfig) Enabled() bool {
	return t.CAFile != ""
}

// ApprovalConfig holds the approval-gate behaviour shared by the execution
// targets (F-13.1).
type ApprovalConfig struct {
	// ParkAfter is the GRACE WINDOW an approval gate tolerates before the
	// waiting worker VOLUNTARILY DETACHES (F-13.1): the worker reports
	// awaiting_approval, polls the decision for up to ParkAfter, and — with
	// no decision — checkpoints the execution (ParkExecution) and exits with
	// the reserved detach code. Fast decisions inside the window proceed
	// seamlessly (no respawn); longer waits evaporate the worker. Zero or
	// negative falls back to DefaultParkAfter (30 s). A step's own
	// `park_after` PARAMETER overrides this per gate. Set via the config
	// file's approval.park_after or the CDROM_APPROVAL_PARK_AFTER env var.
	ParkAfter time.Duration
}

// DefaultParkAfter is the fallback grace window when no configuration (nor a
// step parameter) sets one: thirty seconds absorbs scripted/fast approvals
// without paying the respawn cost, while keeping residency bounded.
const DefaultParkAfter = 30 * time.Second

// EffectiveParkAfter returns the configured grace window, falling back to
// DefaultParkAfter when unset or non-positive.
func (a ApprovalConfig) EffectiveParkAfter() time.Duration {
	if a.ParkAfter > 0 {
		return a.ParkAfter
	}
	return DefaultParkAfter
}

// ParseFlags parses the command-line flags shared by all cdrom binaries.
// It returns the path of the YAML config file given with --config-file
// (empty when the flag was not provided).
func ParseFlags(args []string) (string, error) {
	fs := flag.NewFlagSet("cdrom", flag.ContinueOnError)
	configFile := fs.String("config-file", "", "path to a YAML config file; values override built-in defaults and are overridden by environment variables")
	if err := fs.Parse(args); err != nil {
		return "", fmt.Errorf("config: %w", err)
	}
	return *configFile, nil
}

// Load reads configuration from the environment, falling back to defaults
// suitable for local development.
func Load() (*Config, error) {
	return LoadWithFile("")
}

// LoadWithFile reads configuration from the three layers described in the
// package comment. file is the path to an optional YAML config file; an
// empty string skips the file layer.
func LoadWithFile(file string) (*Config, error) {
	cfg := &Config{
		DBAddress:        DefaultDBAddress,
		SchedulerAddress: DefaultSchedulerAddress,
		ArtifactsAddress: DefaultArtifactsAddress,
		APIAddress:       DefaultAPIAddress,
		APIHTTPAddress:   DefaultAPIHTTPAddress,
		ArtifactsRoot:    "artifacts",
		ArtifactsStore:   "filesystem",
		// F-30.3: the API's gRPC leg runs the RELAXED target stance
		// (TLS-with-server-verification; targets connect without a client
		// certificate and authenticate with the BEARER agent credential — the
		// identity guarantee is the credential, not the cipher suite). The
		// agent's renew-ahead window defaults to 24 h.
		AutoRenewAheadOfExpiry: 24 * time.Hour,
		// The source-fetcher (F-21.2) default: its gRPC address (the cache root
		// and file root default to empty — the fetcher resolves them to their
		// own defaults). Plus the externally-sourced-pipeline refresh defaults
		// (F-21.5.1): the system-default cadence and the global override gate
		// (allowed by default).
		PipelineSourceAddress:          DefaultPipelineSourceAddress,
		PipelineSourceRefreshInterval:  DefaultPipelineSourceRefreshInterval,
		PipelineSourceOverridesAllowed: true,
		PipelineSourceMaxParallel:      0,
		PipelineSourceSyncTimeout:      DefaultPipelineSourceSyncTimeout,
		AgentName:                      defaultAgentName(),
		AgentGroup:                     "default",
		AgentEnvironments:              []string{},
		AgentLabels:                    map[string]string{},
		WorkerName:                     defaultWorkerName(),
		// AgentRoot defaults to empty: the target uses the OS temp dir for its
		// staged working area (F-21.6). Operators on memory-constrained hosts
		// (containers with tmpfs /tmp) set agent_root / CDROM_AGENT_ROOT to a
		// disk-backed path.
		AgentRoot: "",
		DB: database.Config{
			Backend:     database.BackendSQLite,
			SQLitePath:  "cdrom.db",
			PostgresDSN: "",
		},
		TLS: TLSConfig{},
		// UserPassEnabled defaults to true so a local run can sign in with a
		// password (the API's /api/login and /api/register) without a full
		// OIDC client; deployments using an external identity provider can
		// disable it. APIKey.Enabled defaults to true so a local run can mint
		// and use API keys (F-25) without a full OIDC client.
		// ServiceAccount.Enabled defaults to true so a local run can create and
		// use service accounts (F-26) without a full OIDC client.
		Auth: AuthConfig{
			UserPassEnabled: true,
			APIKey:          APIKeyConfig{Enabled: true},
			ServiceAccount:  ServiceAccountConfig{Enabled: true},
		},
		IdP: IdPConfig{
			Issuer:        defaultIdPIssuer,
			KeyLifetime:   90 * 24 * time.Hour,
			RotateBefore:  14 * 24 * time.Hour,
			TokenLifetime:        time.Hour,
			RefreshTokenLifetime: 7 * 24 * time.Hour,
			CheckInterval: time.Hour,
			// The SCIM surface (F-28.1) is disabled by default; its page
			// bound defaults to 100 and its public base is request-derived
			// (unset).
			Scim: ScimConfig{MaxPageSize: DefaultSCIMMaxPageSize},
			// The break-glass escape hatch (F-28.3) is ENABLED by default:
			// the temporal-password lifetime defaults to 24 hours, capped at
			// 7 days, with a live-pool bound of 3.
			BreakGlassEnabled:    DefaultBreakGlassEnabled,
			BreakGlassDefaultTTL: DefaultBreakGlassTTL,
			BreakGlassMaxTTL:     MaxBreakGlassTTL,
			BreakGlassLiveCap:    DefaultBreakGlassLiveCap,
			LocalLoginEnabled:    DefaultLocalLoginEnabled,
		},
		IdPGRPCAddress: DefaultIdPGRPCAddress,
		GRPCAuth:       GRPCAuthConfig{},
		Secrets:        SecretsConfig{},
		// The audit log (F-15) defaults to a local file (audit.log) in JSON,
		// rotated daily, with a 90-day retention pruned hourly. Only the API
		// (and the scheduler, for trigger-fired runs) records audit events.
		Audit: AuditConfig{
			File:          "audit.log",
			Format:        "json",
			Rotation:      "daily",
			Retention:     90 * 24 * time.Hour,
			PruneInterval: 24 * time.Hour,
		},
		// Email (F-18) is unconfigured by default (no SMTP host): an email
		// step fails with a clear error until a host is set.
		Email: EmailConfig{},
		// Webhook (F-18) defaults to a 10s response timeout capped at 60s.
		Webhook: WebhookConfig{
			Timeout:    defaultWebhookTimeout,
			TimeoutMax: defaultWebhookTimeoutMax,
		},
		// Rollback (F-22) defaults to a 5-minute cooling-off between two
		// rollback-origin initiations of the same pipeline.
		Rollback: RollbackConfig{Cooldown: defaultRollbackCooldown},
		// Metrics (F-20) is enabled by default: every binary serves /metrics
		// and /healthz on its dedicated metrics port. Set enabled: false (or
		// CDROM_METRICS_ENABLED=false) to disable the endpoint and recording.
		Metrics: MetricsConfig{Enabled: true},
	}
	if file != "" {
		if err := applyFile(cfg, file); err != nil {
			return nil, err
		}
	}
	applyEnv(cfg)
	if err := cfg.DB.Validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := cfg.Auth.Validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := cfg.GRPCAuth.Validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := cfg.Secrets.Validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := cfg.Audit.Validate(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return cfg, nil
}

// fileConfig mirrors the YAML schema of a config file. Pointer fields
// distinguish "absent" from "set" so a file only overrides the values it
// actually contains.
type fileConfig struct {
	ListenAddress    *string `yaml:"listen_address"`
	DBAddress        *string `yaml:"db_address"`
	SchedulerAddress *string `yaml:"scheduler_address"`
	ArtifactsAddress *string `yaml:"artifacts_address"`
	APIAddress       *string `yaml:"api_address"`
	APIHTTPAddress   *string `yaml:"api_http_address"`
	ArtifactsRoot    *string `yaml:"artifacts_root"`
	ArtifactsStore   *string `yaml:"artifacts_store"`
	PipelineSource   *struct {
		Address      *string `yaml:"address"`
		RepoCacheDir *string `yaml:"repo_cache_dir"`
		FileRoot     *string `yaml:"file_root"`
		// RefreshInterval is the system-default steady-state refresh cadence
		// (F-21.5.1), a duration string (e.g. "2m").
		RefreshInterval *string `yaml:"refresh_interval"`
		// OverridesAllowed is the global admin gate (F-21.5.1): whether a
		// pipeline's file-declared periodicRefresh override is honored at all.
		OverridesAllowed *bool `yaml:"overrides_allowed"`
		// MaxParallel caps the source-refresh loop's simultaneous in-flight
		// syncs (F-21.5.3); 0 (the default) means unlimited.
		MaxParallel *int `yaml:"max_parallel"`
		// SyncTimeout bounds a single source sync (F-21.5.3), a duration
		// string (e.g. "5m").
		SyncTimeout *string `yaml:"sync_timeout"`
	} `yaml:"pipeline_source"`
	AgentName      *string `yaml:"agent_name"`
	AgentGroup     *string `yaml:"agent_group"`
	CredentialFile *string `yaml:"credential_file"`
	// IncarnationFile (F-31 §4, HA): the agent's incarnation file path; empty
	// = beside the credential file.
	IncarnationFile   *string            `yaml:"incarnation_file"`
	AgentEnvironments *[]string          `yaml:"agent_environments"`
	AgentLabels       *map[string]string `yaml:"agent_labels"`
	// AutoRenewAheadOfExpiry (F-30.3): the agent's renew-ahead window, a
	// duration string (e.g. "24h").
	AutoRenewAheadOfExpiry *string `yaml:"auto_renew_ahead_of_expiry"`
	WorkerJobID            *string `yaml:"worker_job_id"`
	WorkerBinary           *string `yaml:"worker_binary"`
	WorkerRoot             *string `yaml:"worker_root"`
	WorkerName             *string `yaml:"worker_name"`
	// ShutdownGrace (F-30.4 slice 3): the graceful-stop drain horizon.
	ShutdownGrace *time.Duration `yaml:"shutdown_grace"`
	// ShutdownKillGrace (F-30.4 slice 3): the graceful-stop interrupt
	// horizon (post-drain, pre-kill).
	ShutdownKillGrace *time.Duration `yaml:"shutdown_kill_grace"`
	// SupervisionBind (F-30.4 slice 2): the supervision channel's listen
	// address; empty = the loopback default.
	SupervisionBind *string `yaml:"supervision_bind"`
	// Approval configures the approval-gate behaviour (F-13.1).
	Approval *approvalFileSection `yaml:"approval"`
	// AgentRoot is the base directory for a target's staged working area
	// (F-21.6); empty means the OS temp dir. Env: CDROM_AGENT_ROOT.
	AgentRoot *string `yaml:"agent_root"`
	DB        *struct {
		Backend     *string `yaml:"backend"`
		SQLitePath  *string `yaml:"sqlite_path"`
		PostgresDSN *string `yaml:"postgres_dsn"`
	} `yaml:"db"`
	TLS *struct {
		CAFile   *string `yaml:"ca_file"`
		CertFile *string `yaml:"cert_file"`
		KeyFile  *string `yaml:"key_file"`
	} `yaml:"tls"`
	Auth *struct {
		Enabled         *bool `yaml:"enabled"`
		UserPassEnabled *bool `yaml:"userpass_enabled"`
		// IdP is the built-in IdP provider section (auth.idp); its name is
		// fixed to "idp".
		IdP *oidcProviderFileSection `yaml:"idp"`
		// Providers is the ordered list of EXTERNAL OIDC identity providers
		// (auth.providers).
		Providers []*oidcProviderFileSection `yaml:"providers"`
		APIKey    *struct {
			Enabled         *bool   `yaml:"enabled"`
			MaxFailures     *int    `yaml:"max_failures"`
			LockoutDuration *string `yaml:"lockout_duration"`
			Pepper          *string `yaml:"pepper"`
		} `yaml:"api_key"`
		ServiceAccount *struct {
			Enabled         *bool   `yaml:"enabled"`
			MaxFailures     *int    `yaml:"max_failures"`
			LockoutDuration *string `yaml:"lockout_duration"`
			Pepper          *string `yaml:"pepper"`
		} `yaml:"service_account"`
	} `yaml:"auth"`
	IdP *struct {
		Issuer        *string   `yaml:"issuer"`
		KeyLifetime   *string   `yaml:"key_lifetime"`
		RotateBefore  *string   `yaml:"rotate_before"`
		TokenLifetime *string   `yaml:"token_lifetime"`
		RefreshTokenLifetime *string `yaml:"refresh_token_lifetime"`
		CheckInterval *string   `yaml:"check_interval"`
		Audiences     *[]string `yaml:"audiences"`
		// AgentCredentialTTL is the deadline horizon for issued/renewed agent
		// credentials (F-30.2), a duration string (e.g. "720h").
		AgentCredentialTTL *string          `yaml:"agent_credential_ttl"`
		GRPCAddress        *string          `yaml:"grpc_address"`
		PasswordPepper     *string          `yaml:"password_pepper"`
		ScimKeysPepper     *string          `yaml:"scim_keys_pepper"`
		Scim               *scimFileSection `yaml:"scim"`
		BreakGlass         *struct {
			Enabled    *bool   `yaml:"enabled"`
			DefaultTTL *string `yaml:"default_ttl"`
			MaxTTL     *string `yaml:"max_ttl"`
			LiveCap    *int    `yaml:"live_cap"`
		} `yaml:"break_glass"`
		// LocalLoginEnabled toggles username/password sign-in (F-28.4 Slice 4).
		LocalLoginEnabled *bool `yaml:"local_login_enabled"`
	} `yaml:"idp"`
	IdPGRPCAddress *string `yaml:"idp_grpc_address"`
	GRPCAuth       *struct {
		Enabled                *bool    `yaml:"enabled"`
		IdPAddress             *string  `yaml:"idp_address"`
		Audiences              []string `yaml:"audiences"`
		ExchangedTokenLifetime *string  `yaml:"exchanged_token_lifetime"`
	} `yaml:"grpc_auth"`
	Secrets *struct {
		Kind *string `yaml:"kind"`
		Key  *string `yaml:"key"`
	} `yaml:"secrets"`
	Audit *struct {
		File          *string `yaml:"file"`
		Format        *string `yaml:"format"`
		Rotation      *string `yaml:"rotation"`
		Retention     *string `yaml:"retention"`
		PruneInterval *string `yaml:"prune_interval"`
	} `yaml:"audit"`
	Email *struct {
		Host     *string `yaml:"host"`
		Port     *int    `yaml:"port"`
		Username *string `yaml:"username"`
		Password *string `yaml:"password"`
		From     *string `yaml:"from"`
		StartTLS *bool   `yaml:"starttls"`
		Insecure *bool   `yaml:"insecure"`
	} `yaml:"email"`
	Webhook *struct {
		Timeout    *string `yaml:"timeout"`
		TimeoutMax *string `yaml:"timeout_max"`
	} `yaml:"webhook"`
	Rollback *struct {
		Cooldown *string `yaml:"cooldown"`
	} `yaml:"rollback"`
	Metrics *struct {
		Enabled *bool   `yaml:"enabled"`
		Addr    *string `yaml:"addr"`
	} `yaml:"metrics"`
}

// applyFile overlays the values from the YAML file at path onto cfg.
func applyFile(cfg *Config, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("config: read %s: %w", path, err)
	}
	var f fileConfig
	if err := yaml.Unmarshal(data, &f); err != nil {
		return fmt.Errorf("config: parse %s: %w", path, err)
	}
	if f.ListenAddress != nil {
		cfg.ListenAddress = *f.ListenAddress
	}
	if f.DBAddress != nil {
		cfg.DBAddress = *f.DBAddress
	}
	if f.SchedulerAddress != nil {
		cfg.SchedulerAddress = *f.SchedulerAddress
	}
	if f.ArtifactsAddress != nil {
		cfg.ArtifactsAddress = *f.ArtifactsAddress
	}
	if f.APIAddress != nil {
		cfg.APIAddress = *f.APIAddress
	}
	if f.APIHTTPAddress != nil {
		cfg.APIHTTPAddress = *f.APIHTTPAddress
	}
	if f.ArtifactsRoot != nil {
		cfg.ArtifactsRoot = *f.ArtifactsRoot
	}
	if f.ArtifactsStore != nil {
		cfg.ArtifactsStore = *f.ArtifactsStore
	}
	if f.PipelineSource != nil {
		if f.PipelineSource.Address != nil {
			cfg.PipelineSourceAddress = *f.PipelineSource.Address
		}
		if f.PipelineSource.RefreshInterval != nil {
			if d, err := time.ParseDuration(*f.PipelineSource.RefreshInterval); err == nil {
				cfg.PipelineSourceRefreshInterval = d
			}
		}
		if f.PipelineSource.OverridesAllowed != nil {
			cfg.PipelineSourceOverridesAllowed = *f.PipelineSource.OverridesAllowed
		}
		if f.PipelineSource.MaxParallel != nil {
			cfg.PipelineSourceMaxParallel = *f.PipelineSource.MaxParallel
		}
		if f.PipelineSource.SyncTimeout != nil {
			if d, err := time.ParseDuration(*f.PipelineSource.SyncTimeout); err == nil {
				cfg.PipelineSourceSyncTimeout = d
			}
		}
		if f.PipelineSource.RepoCacheDir != nil {
			cfg.PipelineSourceRepoCacheDir = *f.PipelineSource.RepoCacheDir
		}
		if f.PipelineSource.FileRoot != nil {
			cfg.PipelineSourceFileRoot = *f.PipelineSource.FileRoot
		}
	}
	if f.AgentName != nil {
		cfg.AgentName = *f.AgentName
	}
	if f.AgentGroup != nil {
		cfg.AgentGroup = *f.AgentGroup
	}
	if f.CredentialFile != nil {
		cfg.CredentialFile = *f.CredentialFile
	}
	if f.IncarnationFile != nil {
		cfg.IncarnationFile = *f.IncarnationFile
	}
	if f.AutoRenewAheadOfExpiry != nil {
		if d, err := time.ParseDuration(*f.AutoRenewAheadOfExpiry); err == nil {
			cfg.AutoRenewAheadOfExpiry = d
		}
	}
	if f.AgentEnvironments != nil {
		cfg.AgentEnvironments = *f.AgentEnvironments
	}
	if f.AgentLabels != nil {
		cfg.AgentLabels = *f.AgentLabels
	}
	if f.WorkerJobID != nil {
		cfg.WorkerJobID = *f.WorkerJobID
	}
	if f.WorkerBinary != nil {
		cfg.WorkerBinary = *f.WorkerBinary
	}
	if f.ShutdownGrace != nil {
		cfg.ShutdownGrace = *f.ShutdownGrace
	}
	if f.ShutdownKillGrace != nil {
		cfg.ShutdownKillGrace = *f.ShutdownKillGrace
	}
	if f.SupervisionBind != nil {
		cfg.SupervisionBind = *f.SupervisionBind
	}
	if f.WorkerRoot != nil {
		cfg.WorkerRoot = *f.WorkerRoot
	}
	if f.WorkerName != nil {
		cfg.WorkerName = *f.WorkerName
	}
	if f.AgentRoot != nil {
		cfg.AgentRoot = *f.AgentRoot
	}
	if f.Approval != nil && f.Approval.ParkAfter != nil {
		if d, err := time.ParseDuration(*f.Approval.ParkAfter); err == nil {
			cfg.Approval.ParkAfter = d
		}
	}
	if f.DB != nil {
		if f.DB.Backend != nil {
			cfg.DB.Backend = database.Backend(*f.DB.Backend)
		}
		if f.DB.SQLitePath != nil {
			cfg.DB.SQLitePath = *f.DB.SQLitePath
		}
		if f.DB.PostgresDSN != nil {
			cfg.DB.PostgresDSN = *f.DB.PostgresDSN
		}
	}
	if f.TLS != nil {
		if f.TLS.CAFile != nil {
			cfg.TLS.CAFile = *f.TLS.CAFile
		}
		if f.TLS.CertFile != nil {
			cfg.TLS.CertFile = *f.TLS.CertFile
		}
		if f.TLS.KeyFile != nil {
			cfg.TLS.KeyFile = *f.TLS.KeyFile
		}
	}
	if f.Auth != nil {
		if f.Auth.Enabled != nil {
			cfg.Auth.Enabled = *f.Auth.Enabled
		}
		if f.Auth.UserPassEnabled != nil {
			cfg.Auth.UserPassEnabled = *f.Auth.UserPassEnabled
		}
		if f.Auth.IdP != nil {
			// The built-in IdP provider section (auth.idp); its name is
			// fixed to "idp" regardless of any name key in the section.
			mergeOIDCProviderFromFile(&cfg.Auth.IdP, f.Auth.IdP)
			cfg.Auth.IdP.Name = "idp"
		}
		if f.Auth.Providers != nil {
			// The file's external-provider array replaces the (empty)
			// default list wholesale; each entry becomes one
			// OIDCProviderConfig. Names are assigned here so Validate can
			// demand uniqueness: unnamed entries are "provider-<index>".
			providers := make([]OIDCProviderConfig, 0, len(f.Auth.Providers))
			for i, entry := range f.Auth.Providers {
				var p OIDCProviderConfig
				mergeOIDCProviderFromFile(&p, entry)
				if p.Name == "" {
					p.Name = fmt.Sprintf("provider-%d", i)
				}
				providers = append(providers, p)
			}
			cfg.Auth.Providers = providers
		}
		if f.Auth.APIKey != nil {
			if f.Auth.APIKey.Enabled != nil {
				cfg.Auth.APIKey.Enabled = *f.Auth.APIKey.Enabled
			}
			if f.Auth.APIKey.MaxFailures != nil {
				cfg.Auth.APIKey.MaxFailures = *f.Auth.APIKey.MaxFailures
			}
			if f.Auth.APIKey.LockoutDuration != nil {
				if d, err := time.ParseDuration(*f.Auth.APIKey.LockoutDuration); err == nil {
					cfg.Auth.APIKey.LockoutDuration = d
				} else {
					return fmt.Errorf("config: parse auth.api_key.lockout_duration %q: %w", *f.Auth.APIKey.LockoutDuration, err)
				}
			}
			if f.Auth.APIKey.Pepper != nil {
				cfg.Auth.APIKey.Pepper = *f.Auth.APIKey.Pepper
			}
		}
		if f.Auth.ServiceAccount != nil {
			if f.Auth.ServiceAccount.Enabled != nil {
				cfg.Auth.ServiceAccount.Enabled = *f.Auth.ServiceAccount.Enabled
			}
			if f.Auth.ServiceAccount.MaxFailures != nil {
				cfg.Auth.ServiceAccount.MaxFailures = *f.Auth.ServiceAccount.MaxFailures
			}
			if f.Auth.ServiceAccount.LockoutDuration != nil {
				if d, err := time.ParseDuration(*f.Auth.ServiceAccount.LockoutDuration); err == nil {
					cfg.Auth.ServiceAccount.LockoutDuration = d
				} else {
					return fmt.Errorf("config: parse auth.service_account.lockout_duration %q: %w", *f.Auth.ServiceAccount.LockoutDuration, err)
				}
			}
			if f.Auth.ServiceAccount.Pepper != nil {
				cfg.Auth.ServiceAccount.Pepper = *f.Auth.ServiceAccount.Pepper
			}
		}
	}
	if f.IdP != nil {
		if f.IdP.Issuer != nil {
			cfg.IdP.Issuer = *f.IdP.Issuer
		}
		if f.IdP.KeyLifetime != nil {
			if d, err := time.ParseDuration(*f.IdP.KeyLifetime); err == nil {
				cfg.IdP.KeyLifetime = d
			} else {
				return fmt.Errorf("config: parse idp.key_lifetime %q: %w", *f.IdP.KeyLifetime, err)
			}
		}
		if f.IdP.RotateBefore != nil {
			if d, err := time.ParseDuration(*f.IdP.RotateBefore); err == nil {
				cfg.IdP.RotateBefore = d
			} else {
				return fmt.Errorf("config: parse idp.rotate_before %q: %w", *f.IdP.RotateBefore, err)
			}
		}
		if f.IdP.TokenLifetime != nil {
			if d, err := time.ParseDuration(*f.IdP.TokenLifetime); err == nil {
				cfg.IdP.TokenLifetime = d
			} else {
				return fmt.Errorf("config: parse idp.token_lifetime %q: %w", *f.IdP.TokenLifetime, err)
			}
		}
		if f.IdP.RefreshTokenLifetime != nil {
			if d, err := time.ParseDuration(*f.IdP.RefreshTokenLifetime); err == nil {
				cfg.IdP.RefreshTokenLifetime = d
			} else {
				return fmt.Errorf("config: parse idp.refresh_token_lifetime %q: %w", *f.IdP.RefreshTokenLifetime, err)
			}
		}
		if f.IdP.CheckInterval != nil {
			if d, err := time.ParseDuration(*f.IdP.CheckInterval); err == nil {
				cfg.IdP.CheckInterval = d
			} else {
				return fmt.Errorf("config: parse idp.check_interval %q: %w", *f.IdP.CheckInterval, err)
			}
		}
		if f.IdP.AgentCredentialTTL != nil {
			if d, err := time.ParseDuration(*f.IdP.AgentCredentialTTL); err == nil {
				cfg.IdP.AgentCredentialTTL = d
			} else {
				return fmt.Errorf("config: parse idp.agent_credential_ttl %q: %w", *f.IdP.AgentCredentialTTL, err)
			}
		}
		if f.IdP.Audiences != nil {
			cfg.IdP.Audiences = *f.IdP.Audiences
		}
		if f.IdP.GRPCAddress != nil {
			cfg.IdP.GRPCAddress = *f.IdP.GRPCAddress
		}
		if f.IdP.PasswordPepper != nil {
			cfg.IdP.PasswordPepper = *f.IdP.PasswordPepper
		}
		if f.IdP.ScimKeysPepper != nil {
			cfg.IdP.ScimKeysPepper = *f.IdP.ScimKeysPepper
		}
		if err := mergeSCIMConfigFromFile(&cfg.IdP.Scim, f.IdP.Scim); err != nil {
			return err
		}
		if bg := f.IdP.BreakGlass; bg != nil {
			if bg.Enabled != nil {
				cfg.IdP.BreakGlassEnabled = *bg.Enabled
			}
			if bg.DefaultTTL != nil {
				d, err := time.ParseDuration(*bg.DefaultTTL)
				if err != nil {
					return fmt.Errorf("config: parse idp.break_glass.default_ttl %q: %w", *bg.DefaultTTL, err)
				}
				cfg.IdP.BreakGlassDefaultTTL = d
			}
			if bg.MaxTTL != nil {
				d, err := time.ParseDuration(*bg.MaxTTL)
				if err != nil {
					return fmt.Errorf("config: parse idp.break_glass.max_ttl %q: %w", *bg.MaxTTL, err)
				}
				cfg.IdP.BreakGlassMaxTTL = d
			}
			if bg.LiveCap != nil {
				cfg.IdP.BreakGlassLiveCap = *bg.LiveCap
			}
		}
		if f.IdP.LocalLoginEnabled != nil {
			cfg.IdP.LocalLoginEnabled = *f.IdP.LocalLoginEnabled
		}
	}
	if f.IdPGRPCAddress != nil {
		cfg.IdPGRPCAddress = *f.IdPGRPCAddress
	}
	if f.GRPCAuth != nil {
		if f.GRPCAuth.Enabled != nil {
			cfg.GRPCAuth.Enabled = *f.GRPCAuth.Enabled
		}
		if f.GRPCAuth.IdPAddress != nil {
			cfg.GRPCAuth.IdPAddress = *f.GRPCAuth.IdPAddress
		}
		if f.GRPCAuth.Audiences != nil {
			cfg.GRPCAuth.Audiences = f.GRPCAuth.Audiences
		}
		if f.GRPCAuth.ExchangedTokenLifetime != nil {
			if d, err := time.ParseDuration(*f.GRPCAuth.ExchangedTokenLifetime); err == nil {
				cfg.GRPCAuth.ExchangedTokenLifetime = d
			} else {
				return fmt.Errorf("config: parse grpc_auth.exchanged_token_lifetime %q: %w", *f.GRPCAuth.ExchangedTokenLifetime, err)
			}
		}
	}
	if f.Secrets != nil {
		if f.Secrets.Kind != nil {
			cfg.Secrets.Kind = *f.Secrets.Kind
		}
		if f.Secrets.Key != nil {
			cfg.Secrets.Key = *f.Secrets.Key
		}
	}
	if f.Audit != nil {
		if f.Audit.File != nil {
			cfg.Audit.File = *f.Audit.File
		}
		if f.Audit.Format != nil {
			cfg.Audit.Format = *f.Audit.Format
		}
		if f.Audit.Rotation != nil {
			cfg.Audit.Rotation = *f.Audit.Rotation
		}
		if f.Audit.Retention != nil {
			if d, err := time.ParseDuration(*f.Audit.Retention); err == nil {
				cfg.Audit.Retention = d
			} else {
				return fmt.Errorf("config: parse audit.retention %q: %w", *f.Audit.Retention, err)
			}
		}
		if f.Audit.PruneInterval != nil {
			if d, err := time.ParseDuration(*f.Audit.PruneInterval); err == nil {
				cfg.Audit.PruneInterval = d
			} else {
				return fmt.Errorf("config: parse audit.prune_interval %q: %w", *f.Audit.PruneInterval, err)
			}
		}
	}
	if f.Email != nil {
		if f.Email.Host != nil {
			cfg.Email.Host = *f.Email.Host
		}
		if f.Email.Port != nil {
			cfg.Email.Port = *f.Email.Port
		}
		if f.Email.Username != nil {
			cfg.Email.Username = *f.Email.Username
		}
		if f.Email.Password != nil {
			cfg.Email.Password = *f.Email.Password
		}
		if f.Email.From != nil {
			cfg.Email.From = *f.Email.From
		}
		if f.Email.StartTLS != nil {
			cfg.Email.StartTLS = f.Email.StartTLS
		}
		if f.Email.Insecure != nil {
			cfg.Email.Insecure = *f.Email.Insecure
		}
	}
	if f.Webhook != nil {
		if f.Webhook.Timeout != nil {
			if d, err := time.ParseDuration(*f.Webhook.Timeout); err == nil {
				cfg.Webhook.Timeout = d
			} else {
				return fmt.Errorf("config: parse webhook.timeout %q: %w", *f.Webhook.Timeout, err)
			}
		}
		if f.Webhook.TimeoutMax != nil {
			if d, err := time.ParseDuration(*f.Webhook.TimeoutMax); err == nil {
				cfg.Webhook.TimeoutMax = d
			} else {
				return fmt.Errorf("config: parse webhook.timeout_max %q: %w", *f.Webhook.TimeoutMax, err)
			}
		}
	}
	if f.Rollback != nil {
		if f.Rollback.Cooldown != nil {
			if d, err := time.ParseDuration(*f.Rollback.Cooldown); err == nil {
				cfg.Rollback.Cooldown = d
			} else {
				return fmt.Errorf("config: parse rollback.cooldown %q: %w", *f.Rollback.Cooldown, err)
			}
		}
	}
	if f.Metrics != nil {
		if f.Metrics.Enabled != nil {
			cfg.Metrics.Enabled = *f.Metrics.Enabled
		}
		if f.Metrics.Addr != nil {
			cfg.Metrics.Addr = *f.Metrics.Addr
		}
	}
	return nil
}

// applyEnv overlays the environment variables onto cfg.
func applyEnv(cfg *Config) {
	cfg.DBAddress = envOr("CDROM_DB_ADDR", cfg.DBAddress)
	cfg.SchedulerAddress = envOr("CDROM_SCHEDULER_ADDR", cfg.SchedulerAddress)
	cfg.ArtifactsAddress = envOr("CDROM_ARTIFACTS_ADDR", cfg.ArtifactsAddress)
	cfg.APIAddress = envOr("CDROM_API_ADDR", cfg.APIAddress)
	cfg.APIHTTPAddress = envOr("CDROM_API_HTTP_ADDR", cfg.APIHTTPAddress)
	cfg.ListenAddress = envOr("CDROM_LISTEN_ADDR", cfg.ListenAddress)
	cfg.ArtifactsRoot = envOr("CDROM_ARTIFACTS_ROOT", cfg.ArtifactsRoot)
	cfg.ArtifactsStore = envOr("CDROM_ARTIFACTS_STORE", cfg.ArtifactsStore)
	// Source-fetcher (F-21.2): the gRPC address the API dials, and the
	// fetcher's own cache root and file root.
	cfg.PipelineSourceAddress = envOr("CDROM_PIPELINE_SOURCE_ADDR", cfg.PipelineSourceAddress)
	cfg.PipelineSourceRepoCacheDir = envOr("CDROM_PIPELINE_SOURCE_REPO_CACHE_DIR", cfg.PipelineSourceRepoCacheDir)
	cfg.PipelineSourceFileRoot = envOr("CDROM_PIPELINE_SOURCE_FILE_ROOT", cfg.PipelineSourceFileRoot)
	if v := os.Getenv("CDROM_PIPELINE_SOURCE_REFRESH_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.PipelineSourceRefreshInterval = d
		}
	}
	if v := os.Getenv("CDROM_PIPELINE_SOURCE_OVERRIDES_ALLOWED"); v != "" {
		cfg.PipelineSourceOverridesAllowed = v == "true" || v == "1"
	}
	if v := os.Getenv("CDROM_PIPELINE_SOURCE_MAX_PARALLEL"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.PipelineSourceMaxParallel = n
		}
	}
	if v := os.Getenv("CDROM_PIPELINE_SOURCE_SYNC_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.PipelineSourceSyncTimeout = d
		}
	}
	cfg.AgentName = envOr("CDROM_AGENT_NAME", cfg.AgentName)
	cfg.AgentGroup = envOr("CDROM_AGENT_GROUP", cfg.AgentGroup)
	cfg.CredentialFile = envOr("CDROM_AGENT_CREDENTIAL_FILE", cfg.CredentialFile)
	cfg.IncarnationFile = envOr("CDROM_AGENT_INCARNATION_FILE", cfg.IncarnationFile)
	if v := os.Getenv("CDROM_AGENT_AUTO_RENEW_AHEAD_OF_EXPIRY"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.AutoRenewAheadOfExpiry = d
		}
	}
	if v := os.Getenv("CDROM_AGENT_ENVIRONMENTS"); v != "" {
		cfg.AgentEnvironments = splitAndTrim(v)
	}
	if v := os.Getenv("CDROM_AGENT_LABELS"); v != "" {
		cfg.AgentLabels = parseLabels(v)
	}
	cfg.WorkerJobID = envOr("CDROM_WORKER_JOB_ID", cfg.WorkerJobID)
	cfg.WorkerBinary = envOr("CDROM_AGENT_WORKER_BINARY", cfg.WorkerBinary)
	cfg.SupervisionBind = envOr("CDROM_SUPERVISION_BIND", cfg.SupervisionBind)
	if v := os.Getenv("CDROM_SHUTDOWN_GRACE"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.ShutdownGrace = d
		}
	}
	if v := os.Getenv("CDROM_SHUTDOWN_KILL_GRACE"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.ShutdownKillGrace = d
		}
	}
	cfg.WorkerRoot = envOr("CDROM_WORKER_ROOT", cfg.WorkerRoot)
	cfg.WorkerName = envOr("CDROM_WORKER_NAME", cfg.WorkerName)
	cfg.AgentRoot = envOr("CDROM_AGENT_ROOT", cfg.AgentRoot)
	if v := os.Getenv("CDROM_APPROVAL_PARK_AFTER"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Approval.ParkAfter = d
		}
	}
	cfg.DB.Backend = database.Backend(envOr("CDROM_DB_BACKEND", string(cfg.DB.Backend)))
	cfg.DB.SQLitePath = envOr("CDROM_DB_SQLITE_PATH", cfg.DB.SQLitePath)
	cfg.DB.PostgresDSN = envOr("CDROM_DB_POSTGRES_DSN", cfg.DB.PostgresDSN)
	cfg.TLS.CAFile = envOr("CDROM_TLS_CA_FILE", cfg.TLS.CAFile)
	cfg.TLS.CertFile = envOr("CDROM_TLS_CERT_FILE", cfg.TLS.CertFile)
	cfg.TLS.KeyFile = envOr("CDROM_TLS_KEY_FILE", cfg.TLS.KeyFile)
	if v := os.Getenv("CDROM_AUTH_ENABLED"); v != "" {
		cfg.Auth.Enabled = v == "true" || v == "1"
	}
	if v := os.Getenv("CDROM_AUTH_USERPASS_ENABLED"); v != "" {
		cfg.Auth.UserPassEnabled = v == "true" || v == "1"
	}
	// API-key authentication (F-25).
	if v := os.Getenv("CDROM_AUTH_APIKEY_ENABLED"); v != "" {
		cfg.Auth.APIKey.Enabled = v == "true" || v == "1"
	}
	if v := os.Getenv("CDROM_AUTH_APIKEY_MAX_FAILURES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Auth.APIKey.MaxFailures = n
		}
	}
	if v := os.Getenv("CDROM_AUTH_APIKEY_LOCKOUT_DURATION"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Auth.APIKey.LockoutDuration = d
		}
	}
	cfg.Auth.APIKey.Pepper = envOr("CDROM_AUTH_APIKEY_PEPPER", cfg.Auth.APIKey.Pepper)
	// Service-account authentication (F-26).
	if v := os.Getenv("CDROM_AUTH_SERVICEACCOUNT_ENABLED"); v != "" {
		cfg.Auth.ServiceAccount.Enabled = v == "true" || v == "1"
	}
	if v := os.Getenv("CDROM_AUTH_SERVICEACCOUNT_MAX_FAILURES"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Auth.ServiceAccount.MaxFailures = n
		}
	}
	if v := os.Getenv("CDROM_AUTH_SERVICEACCOUNT_LOCKOUT_DURATION"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Auth.ServiceAccount.LockoutDuration = d
		}
	}
	cfg.Auth.ServiceAccount.Pepper = envOr("CDROM_AUTH_SERVICEACCOUNT_PEPPER", cfg.Auth.ServiceAccount.Pepper)
	// Legacy env vars (CDROM_AUTH_ISSUER, ...) fill the built-in IdP
	// provider (auth.idp); external providers are configured only in the
	// file's auth.providers array.
	if anyLegacyAuthEnvSet() {
		cfg.Auth.IdP.Name = "idp"
		cfg.Auth.IdP.Issuer = envOr("CDROM_AUTH_ISSUER", cfg.Auth.IdP.Issuer)
		cfg.Auth.IdP.ClientID = envOr("CDROM_AUTH_CLIENT_ID", cfg.Auth.IdP.ClientID)
		cfg.Auth.IdP.ClientSecret = envOr("CDROM_AUTH_CLIENT_SECRET", cfg.Auth.IdP.ClientSecret)
		cfg.Auth.IdP.RedirectURL = envOr("CDROM_AUTH_REDIRECT_URL", cfg.Auth.IdP.RedirectURL)
		cfg.Auth.IdP.TokenAudience = envOr("CDROM_AUTH_TOKEN_AUDIENCE", cfg.Auth.IdP.TokenAudience)
		cfg.Auth.IdP.SubjectClaim = envOr("CDROM_AUTH_SUBJECT_CLAIM", cfg.Auth.IdP.SubjectClaim)
		// JWT claim mapping for RBAC (F-14): a configurable claim is read
		// from a token and its values mapped to role names.
		// CDROM_AUTH_ROLE_MAPPINGS is a comma-separated list of
		// "claimValue=roleName" pairs.
		cfg.Auth.IdP.Roles.RoleClaim = envOr("CDROM_AUTH_ROLE_CLAIM", cfg.Auth.IdP.Roles.RoleClaim)
		if v := os.Getenv("CDROM_AUTH_ROLE_CLAIM_AS_NAMES"); v != "" {
			cfg.Auth.IdP.Roles.RoleClaimAsNames = v == "true" || v == "1"
		}
		if v := os.Getenv("CDROM_AUTH_ROLE_MAPPINGS"); v != "" {
			cfg.Auth.IdP.Roles.RoleMappings = parseRoleMappings(v)
		}
		// Sign-in-page presentation metadata for the IdP provider.
		cfg.Auth.IdP.UI.DisplayName = envOr("CDROM_AUTH_DISPLAY_NAME", cfg.Auth.IdP.UI.DisplayName)
		cfg.Auth.IdP.UI.Description = envOr("CDROM_AUTH_DESCRIPTION", cfg.Auth.IdP.UI.Description)
		cfg.Auth.IdP.UI.Icon = envOr("CDROM_AUTH_ICON", cfg.Auth.IdP.UI.Icon)
		if v := os.Getenv("CDROM_AUTH_SHOW_IN_UI"); v != "" {
			b := v == "true" || v == "1"
			cfg.Auth.IdP.UI.ShowInUI = &b
		}
		if v := os.Getenv("CDROM_AUTH_AUTO_LOGIN"); v != "" {
			cfg.Auth.IdP.UI.AutoLogin = v == "true" || v == "1"
		}
	}
	cfg.IdP.Issuer = envOr("CDROM_IDP_ISSUER", cfg.IdP.Issuer)
	cfg.IdP.GRPCAddress = envOr("CDROM_IDP_GRPC_ADDR", cfg.IdP.GRPCAddress)
	cfg.IdPGRPCAddress = envOr("CDROM_IDP_GRPC_ADDR", cfg.IdPGRPCAddress)
	cfg.IdP.PasswordPepper = envOr("CDROM_IDP_PASSWORD_PEPPER", cfg.IdP.PasswordPepper)
	if v := envOr("CDROM_IDP_KEY_LIFETIME", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdP.KeyLifetime = d
		}
	}
	if v := envOr("CDROM_IDP_ROTATE_BEFORE", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdP.RotateBefore = d
		}
	}
	if v := envOr("CDROM_IDP_TOKEN_LIFETIME", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdP.TokenLifetime = d
		}
	}
	if v := envOr("CDROM_IDP_REFRESH_TOKEN_LIFETIME", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdP.RefreshTokenLifetime = d
		}
	}
	if v := envOr("CDROM_IDP_CHECK_INTERVAL", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdP.CheckInterval = d
		}
	}
	if v := envOr("CDROM_IDP_AGENT_CREDENTIAL_TTL", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdP.AgentCredentialTTL = d
		}
	}
	cfg.IdP.PasswordPepper = envOr("CDROM_IDP_PASSWORD_PEPPER", cfg.IdP.PasswordPepper)
	cfg.IdP.ScimKeysPepper = envOr("CDROM_IDP_SCIM_KEYS_PEPPER", cfg.IdP.ScimKeysPepper)
	// Break-glass escape hatch (F-28.3).
	if v := os.Getenv("CDROM_IDP_BREAK_GLASS_ENABLED"); v != "" {
		cfg.IdP.BreakGlassEnabled = v == "true" || v == "1"
	}
	if v := os.Getenv("CDROM_IDP_BREAK_GLASS_DEFAULT_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdP.BreakGlassDefaultTTL = d
		}
	}
	if v := os.Getenv("CDROM_IDP_BREAK_GLASS_MAX_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdP.BreakGlassMaxTTL = d
		}
	}
	if v := os.Getenv("CDROM_IDP_BREAK_GLASS_LIVE_CAP"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.IdP.BreakGlassLiveCap = n
		}
	}
	// Local-login switch (F-28.4 Slice 4): false = SSO-only (standing logins
	// and registration refused; break-glass temporal logins still admitted).
	if v := os.Getenv("CDROM_IDP_LOCAL_LOGIN_ENABLED"); v != "" {
		cfg.IdP.LocalLoginEnabled = v == "true" || v == "1"
	}
	// SCIM provisioning surface (F-28.1). CDROM_SCIM_GROUP_ROLE_MAPPINGS is a
	// comma-separated list of "groupName=roleName" pairs.
	if v := os.Getenv("CDROM_SCIM_ENABLED"); v != "" {
		cfg.IdP.Scim.Enabled = v == "true" || v == "1"
	}
	cfg.IdP.Scim.PublicBase = envOr("CDROM_SCIM_PUBLIC_BASE", cfg.IdP.Scim.PublicBase)
	if v := os.Getenv("CDROM_SCIM_MAX_PAGE_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.IdP.Scim.MaxPageSize = n
		}
	}
	if v := os.Getenv("CDROM_SCIM_MEMO_TTL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.IdP.Scim.MemoTTL = d
		}
	}
	if v := os.Getenv("CDROM_SCIM_GROUP_ROLE_MAPPINGS"); v != "" {
		cfg.IdP.Scim.GroupRoleMappings = parseRoleMappings(v)
	}
	if v := os.Getenv("CDROM_GRPC_AUTH_ENABLED"); v != "" {
		cfg.GRPCAuth.Enabled = v == "true" || v == "1"
	}
	cfg.GRPCAuth.IdPAddress = envOr("CDROM_GRPC_AUTH_IDP_ADDR", cfg.GRPCAuth.IdPAddress)
	if v := os.Getenv("CDROM_GRPC_AUTH_AUDIENCES"); v != "" {
		cfg.GRPCAuth.Audiences = splitAndTrim(v)
	}
	if v := envOr("CDROM_GRPC_AUTH_EXCHANGED_TOKEN_LIFETIME", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.GRPCAuth.ExchangedTokenLifetime = d
		}
	}
	cfg.Secrets.Kind = envOr("CDROM_SECRETS_KIND", cfg.Secrets.Kind)
	cfg.Secrets.Key = envOr("CDROM_SECRETS_KEY", cfg.Secrets.Key)
	// Audit log (F-15).
	cfg.Audit.File = envOr("CDROM_AUDIT_FILE", cfg.Audit.File)
	cfg.Audit.Format = envOr("CDROM_AUDIT_FORMAT", cfg.Audit.Format)
	cfg.Audit.Rotation = envOr("CDROM_AUDIT_ROTATION", cfg.Audit.Rotation)
	if v := envOr("CDROM_AUDIT_RETENTION", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Audit.Retention = d
		}
	}
	if v := envOr("CDROM_AUDIT_PRUNE_INTERVAL", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Audit.PruneInterval = d
		}
	}
	// Email (F-18): the SMTP server the API sends notification emails from.
	cfg.Email.Host = envOr("CDROM_EMAIL_HOST", cfg.Email.Host)
	if v := envOr("CDROM_EMAIL_PORT", ""); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Email.Port = n
		}
	}
	cfg.Email.Username = envOr("CDROM_EMAIL_USERNAME", cfg.Email.Username)
	cfg.Email.Password = envOr("CDROM_EMAIL_PASSWORD", cfg.Email.Password)
	cfg.Email.From = envOr("CDROM_EMAIL_FROM", cfg.Email.From)
	if v := os.Getenv("CDROM_EMAIL_STARTTLS"); v != "" {
		b := v == "true" || v == "1"
		cfg.Email.StartTLS = &b
	}
	if v := os.Getenv("CDROM_EMAIL_INSECURE"); v != "" {
		cfg.Email.Insecure = v == "true" || v == "1"
	}
	// Webhook (F-18): the API's webhook response timeout and its cap.
	if v := envOr("CDROM_WEBHOOK_TIMEOUT", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Webhook.Timeout = d
		}
	}
	if v := envOr("CDROM_WEBHOOK_TIMEOUT_MAX", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Webhook.TimeoutMax = d
		}
	}
	if v := envOr("CDROM_ROLLBACK_COOLDOWN", ""); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.Rollback.Cooldown = d
		}
	}
	// Metrics (F-20): the dedicated metrics endpoint. Enabled by default; the
	// address defaults to the component's own port when unset.
	if v := os.Getenv("CDROM_METRICS_ENABLED"); v != "" {
		cfg.Metrics.Enabled = v == "true" || v == "1"
	}
	cfg.Metrics.Addr = envOr("CDROM_METRICS_ADDR", cfg.Metrics.Addr)
}

// anyLegacyAuthEnvSet reports whether any of the legacy single-provider
// CDROM_AUTH_* env vars is set (so applyEnv synthesizes/overlays a provider
// only when the operator actually used them).
func anyLegacyAuthEnvSet() bool {
	for _, key := range []string{
		"CDROM_AUTH_ISSUER", "CDROM_AUTH_CLIENT_ID", "CDROM_AUTH_REDIRECT_URL",
		"CDROM_AUTH_TOKEN_AUDIENCE", "CDROM_AUTH_SUBJECT_CLAIM",
		"CDROM_AUTH_ROLE_CLAIM", "CDROM_AUTH_ROLE_CLAIM_AS_NAMES",
		"CDROM_AUTH_ROLE_MAPPINGS",
		"CDROM_AUTH_DISPLAY_NAME", "CDROM_AUTH_DESCRIPTION", "CDROM_AUTH_ICON",
		"CDROM_AUTH_SHOW_IN_UI", "CDROM_AUTH_AUTO_LOGIN",
	} {
		if os.Getenv(key) != "" {
			return true
		}
	}
	return false
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// parseRoleMappings parses a comma-separated list of "claimValue=roleName"
// pairs (the CDROM_AUTH_ROLE_MAPPINGS env var) into a claim-value -> role-name
// map (F-14). Entries without an "=" are ignored.
func parseRoleMappings(s string) map[string]string {
	out := map[string]string{}
	for _, pair := range strings.Split(s, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		key, value, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		out[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	return out
}

// oidcProviderFileSection is one entry of the config file's
// auth.providers array (or the auth.idp section): one OIDC identity
// provider. Scalar fields are pointers so a present-but-empty value still
// overrides (matching the house convention); a present roles map replaces
// wholesale.
type oidcProviderFileSection struct {
	Name          *string                `yaml:"name"`
	Issuer        *string                `yaml:"issuer"`
	ClientID      *string                `yaml:"client_id"`
	ClientSecret  *string                `yaml:"client_secret"`
	RedirectURL   *string                `yaml:"redirect_url"`
	Scopes        []string               `yaml:"scopes"`
	TokenAudience *string                `yaml:"token_audience"`
	SubjectClaim  *string                `yaml:"subject_claim"`
	Roles         *rolesFileSection      `yaml:"roles"`
	UI            *providerUIFileSection `yaml:"ui"`
}

// providerUIFileSection is the nullable ui subsection of one OIDC provider
// (sign-in-page presentation metadata).
type providerUIFileSection struct {
	DisplayName *string `yaml:"display_name"`
	Description *string `yaml:"description"`
	Icon        *string `yaml:"icon"`
	ShowInUI    *bool   `yaml:"show_in_ui"`
	AutoLogin   *bool   `yaml:"auto_login"`
}

// rolesFileSection is the nullable roles subsection of one OIDC provider
// (F-14 claim mapping).
type rolesFileSection struct {
	RoleClaim        *string           `yaml:"role_claim"`
	RoleMappings     map[string]string `yaml:"role_mappings"`
	RoleClaimAsNames *bool             `yaml:"role_claim_as_names"`
}

// mergeOIDCProviderFromFile folds one file entry into dst (a provider
// synthesized from the legacy env vars, or a fresh one). Nil entries are
// no-ops; a present roles map replaces.
func mergeOIDCProviderFromFile(dst *OIDCProviderConfig, src *oidcProviderFileSection) {
	if src == nil {
		return
	}
	if src.Name != nil {
		dst.Name = *src.Name
	}
	if src.Issuer != nil {
		dst.Issuer = *src.Issuer
	}
	if src.ClientID != nil {
		dst.ClientID = *src.ClientID
	}
	if src.ClientSecret != nil {
		dst.ClientSecret = *src.ClientSecret
	}
	if src.RedirectURL != nil {
		dst.RedirectURL = *src.RedirectURL
	}
	if src.Scopes != nil {
		dst.Scopes = src.Scopes
	}
	if src.TokenAudience != nil {
		dst.TokenAudience = *src.TokenAudience
	}
	if src.SubjectClaim != nil {
		dst.SubjectClaim = *src.SubjectClaim
	}
	if src.Roles != nil {
		if src.Roles.RoleClaim != nil {
			dst.Roles.RoleClaim = *src.Roles.RoleClaim
		}
		if src.Roles.RoleMappings != nil {
			dst.Roles.RoleMappings = src.Roles.RoleMappings
		}
		if src.Roles.RoleClaimAsNames != nil {
			dst.Roles.RoleClaimAsNames = *src.Roles.RoleClaimAsNames
		}
	}
	if src.UI != nil {
		if src.UI.DisplayName != nil {
			dst.UI.DisplayName = *src.UI.DisplayName
		}
		if src.UI.Description != nil {
			dst.UI.Description = *src.UI.Description
		}
		if src.UI.Icon != nil {
			dst.UI.Icon = *src.UI.Icon
		}
		if src.UI.ShowInUI != nil {
			dst.UI.ShowInUI = src.UI.ShowInUI
		}
		if src.UI.AutoLogin != nil {
			dst.UI.AutoLogin = *src.UI.AutoLogin
		}
	}
}

// approvalFileSection is the nullable approval section of the config file
// (F-13.1).
type approvalFileSection struct {
	// ParkAfter is the approval gate's grace window before the waiting worker
	// voluntarily detaches (F-13.1); a Go duration string (e.g. "30s").
	ParkAfter *string `yaml:"park_after"`
}

// scimFileSection is the nullable idp.scim section of the config file
// (F-28.1).
type scimFileSection struct {
	Enabled           *bool             `yaml:"enabled"`
	PublicBase        *string           `yaml:"public_base"`
	GroupRoleMappings map[string]string `yaml:"group_role_mappings"`
	MaxPageSize       *int              `yaml:"max_page_size"`
	MemoTTL           *string           `yaml:"memo_ttl"`
}

// mergeSCIMConfigFromFile folds the file's idp.scim section (nullable
// scalars; a present map replaces) into dst (F-28.1). Returns an error when
// a present duration isn't parseable (house convention: malformed durations
// are load-time faults, not silent defaults). Extracted so the merge is
// unit-testable in isolation.
func mergeSCIMConfigFromFile(dst *ScimConfig, src *scimFileSection) error {
	if src == nil {
		return nil
	}
	if src.Enabled != nil {
		dst.Enabled = *src.Enabled
	}
	if src.PublicBase != nil {
		dst.PublicBase = *src.PublicBase
	}
	if src.MaxPageSize != nil {
		dst.MaxPageSize = *src.MaxPageSize
	}
	if src.GroupRoleMappings != nil {
		dst.GroupRoleMappings = src.GroupRoleMappings
	}
	if src.MemoTTL != nil {
		d, err := time.ParseDuration(strings.TrimSpace(*src.MemoTTL))
		if err != nil {
			return fmt.Errorf("invalid idp.scim.memo_ttl %q: %w", *src.MemoTTL, err)
		}
		dst.MemoTTL = d
	}
	return nil
}

// defaultAgentName is the default identity of a resident agent: the host
// name it runs on. When the host name cannot be determined it falls back
// to "agent". Platforms that assign churning host names (many container
// setups) must set a STABLE agent_name: the agent's credential (F-30.3)
// is issued to the presenting name, and the supervision channel's resume
// admission (F-30.4) admits a reconnecting worker only when its ticket
// names this agent — a drifted name strands the worker's observations.
func defaultAgentName() string {
	if host, err := os.Hostname(); err == nil && host != "" {
		return host
	}
	return "agent"
}

// defaultWorkerName is the default identity of an ephemeral worker: the host
// name it runs on. When the host name cannot be determined it falls back to
// "worker". It is the same mechanism an agent's name is set by (a config
// value that can be overridden by a file or environment variable), so an
// agent and a worker are identified the same way.
func defaultWorkerName() string {
	if host, err := os.Hostname(); err == nil && host != "" {
		return host
	}
	return "worker"
}

// splitAndTrim splits s on commas and trims surrounding whitespace from each
// part, dropping empty parts.
func splitAndTrim(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// parseLabels parses a comma-separated list of "key=value" pairs (the
// CDROM_AGENT_LABELS env var) into a key -> value map (F-29). Entries without
// an "=" are treated as a key with an empty value.
func parseLabels(s string) map[string]string {
	out := map[string]string{}
	for _, pair := range strings.Split(s, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		key, value, _ := strings.Cut(pair, "=")
		out[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	return out
}
