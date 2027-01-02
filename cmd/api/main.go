// Command api is the Cdrom API/controller service.
//
// It is the single control plane. It exposes the HTTP API consumed by the UI
// and a gRPC API consumed by execution targets (agents, agents) and the
// scheduler. It routes requests to the service layer (database, scheduler,
// artifacts) and holds the agents' WatchJobs streams. No business logic
// belongs here.
package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"

	"cdrom/internal/api"
	"cdrom/internal/auth"
	"cdrom/internal/authz"
	"cdrom/internal/config"
	apipb "cdrom/internal/gen/cdrom/api/v1"
	artifactspb "cdrom/internal/gen/cdrom/artifacts/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
	idppb "cdrom/internal/gen/cdrom/idp/v1"
	pipelinesourcepb "cdrom/internal/gen/cdrom/pipelinesource/v1"
	schedpb "cdrom/internal/gen/cdrom/scheduler/v1"
	"cdrom/internal/grpcutil"
	"cdrom/internal/logging"
	"cdrom/internal/metrics"
	"cdrom/internal/secrets"
	"cdrom/internal/webhook"
)

func main() {
	logger := logging.New()

	configFile, err := config.ParseFlags(os.Args[1:])
	if err != nil {
		logger.Error("config: parse flags", "err", err)
		os.Exit(1)
	}
	cfg, err := config.LoadWithFile(configFile)
	if err != nil {
		logger.Error("config: invalid", "err", err)
		os.Exit(1)
	}

	// The API's own gRPC listen address (dial target for agents, agents,
	// and the scheduler).
	grpcAddr := cfg.ListenAddress
	if grpcAddr == "" {
		grpcAddr = config.DefaultAPIAddress
	}
	// The API's HTTP listen address (for the UI).
	httpAddr := cfg.APIHTTPAddress
	if httpAddr == "" {
		httpAddr = config.DefaultAPIHTTPAddress
	}

	ctx := context.Background()

	// Metrics (F-20): the API serves /metrics and /healthz on a dedicated
	// metrics port (separate from its gRPC and UI HTTP ports). When disabled
	// (metrics.enabled: false) the listener is not started and recording is a
	// no-op (the metric set is nil).
	var apiMetrics *metrics.APIMetrics
	var apiStatsHandler stats.Handler
	metricsAddr := cfg.Metrics.Addr
	if metricsAddr == "" {
		metricsAddr = metrics.DefaultMetricsAddr("api")
	}
	if cfg.Metrics.Enabled {
		collector := metrics.NewCollector()
		apiMetrics = metrics.NewAPIMetrics(collector.Registry)
		apiStatsHandler = metrics.NewStatsHandler(collector.Registry)
		go func() {
			if err := collector.StartMetrics(ctx, metricsAddr); err != nil {
				logger.Error("metrics: start", "addr", metricsAddr, "err", err)
			}
		}()
		logger.Info("cdrom api metrics starting", "addr", metricsAddr)
	}

	dbConn, err := grpcutil.Dial(ctx, cfg.DBAddress, cfg.TLS)
	if err != nil {
		logger.Error("dial database", "addr", cfg.DBAddress, "err", err)
		os.Exit(1)
	}
	defer dbConn.Close()
	schedConn, err := grpcutil.Dial(ctx, cfg.SchedulerAddress, cfg.TLS)
	if err != nil {
		logger.Error("dial scheduler", "addr", cfg.SchedulerAddress, "err", err)
		os.Exit(1)
	}
	defer schedConn.Close()
	artConn, err := grpcutil.Dial(ctx, cfg.ArtifactsAddress, cfg.TLS)
	if err != nil {
		logger.Error("dial artifacts", "addr", cfg.ArtifactsAddress, "err", err)
		os.Exit(1)
	}
	defer artConn.Close()
	// The source-fetcher (F-21.2): the API dials it to pull an
	// externally-sourced pipeline's definition file (F-21.5.2). The dial is
	// lazy (grpc.NewClient), so it does not require the fetcher to be up yet —
	// a fetch only happens when a source is synced.
	psConn, err := grpcutil.Dial(ctx, cfg.PipelineSourceAddress, cfg.TLS)
	if err != nil {
		logger.Error("dial pipelinesource", "addr", cfg.PipelineSourceAddress, "err", err)
		os.Exit(1)
	}
	defer psConn.Close()

	clients := api.Clients{
		Database:       dbpb.NewDatabaseClient(dbConn),
		Scheduler:      schedpb.NewSchedulerClient(schedConn),
		Artifacts:      artifactspb.NewArtifactsClient(artConn),
		PipelineSource: pipelinesourcepb.NewPipelineSourceClient(psConn),
	}

	// The secret store (F-12): encrypts a pipeline's secret plaintexts on
	// create/update and decrypts them at dispatch. The built-in AES store is
	// always available: when no key is configured it falls back to an all-zero
	// key, so secrets can be exercised in test / local-dev scenarios without a
	// real key (the zero key provides no real security). It draws each nonce
	// from a counter kept in the database (via the Database service's
	// NextSecretNonce RPC), so every API replica shares one sequence and can
	// never reuse a nonce.
	secretStore, err := secrets.NewStore(cfg.Secrets, &dbNonceSource{db: clients.Database})
	if err != nil {
		logger.Error("secrets: init", "err", err)
		os.Exit(1)
	}
	if cfg.Secrets.Key == "" {
		logger.Error("================================================================")
		logger.Error("SECURITY WARNING: NO SECRETS ENCRYPTION KEY IS CONFIGURED")
		logger.Error("================================================================")
		logger.Error("The API is encrypting pipeline secrets with an ALL-ZERO key.")
		logger.Error("This provides NO real security: anyone who can read the stored")
		logger.Error("ciphertext can decrypt every secret. Set CDROM_SECRETS_KEY (or the")
		logger.Error("'secrets.key' config) to a real 32-byte base64 AES-256 key before")
		logger.Error("running in production. Generate one with: openssl rand -base64 32")
		logger.Error("================================================================")
	}

	// Event hub backing the /api/ws WebSocket endpoint; both the HTTP server
	// (snapshot + stream) and the gRPC server (publish) share it.
	hub := api.NewEventHub()

	// HTTP client for talking to the IdP's OIDC surface (discovery and code
	// exchange). When TLS is configured it trusts the shared CA and presents
	// the API's client certificate, so it can reach an IdP that serves TLS.
	idpHTTPClient, err := grpcutil.HTTPClient(cfg.TLS)
	if err != nil {
		logger.Error("idp: http client", "err", err)
		os.Exit(1)
	}

	// gRPC client for the IdP's API-only surface (job-token minting and user
	// management). When TLS is configured it uses mTLS, so only the API (a
	// CA-signed client) can mint job tokens or manage users. The dial is lazy
	// (grpc.NewClient), so it does not require the IdP to be up yet.
	idpConn, err := grpcutil.Dial(ctx, cfg.IdPGRPCAddress, cfg.TLS)
	if err != nil {
		logger.Error("dial idp", "addr", cfg.IdPGRPCAddress, "err", err)
		os.Exit(1)
	}
	defer idpConn.Close()
	idpClient := idppb.NewIdPClient(idpConn)

	// Authentication for the UI-facing HTTP surface. Disabled by default; when
	// enabled it performs OIDC discovery (a network call) here. The API is a
	// pure token verifier: clients present the OAuth token they obtained from
	// the IdP as `Authorization: Bearer <token>`.
	authBundle, err := auth.NewWithClient(ctx, cfg.Auth, idpHTTPClient)
	if err != nil {
		logger.Error("auth: init", "err", err)
		os.Exit(1)
	}
	authBundle.SetLogger(logger)
	// The admission gate (F-28.4 Slice 3): every authenticated HUMAN user
	// principal (OIDC token or user API key) is adjudicated by the IdP PER
	// REQUEST (no caching — a SCIM-driven deactivation bites the next hop).
	// Attached unconditionally: the middleware only engages it for verified
	// human principals, so the auth-disabled passthrough (synthetic admin)
	// and machine principals (service accounts; job tokens never traverse
	// this surface) remain ungated. IdP unreachable ⇒ fail closed (503).
	authBundle.SetAdmissionPolicy(api.NewAdmissionPolicy(idpClient, apiMetrics))

	// The API's HTTP server. When username/password authentication is enabled
	// (the default for local development) the API attaches a proxy client to
	// the IdP so the UI can sign in via /api/login and register via
	// /api/register — the real logic (password verification, token minting,
	// user storage) lives in the IdP. The IdP's base URL is the configured
	// auth issuer, falling back to the default IdP address.
	apiServer := api.New(clients, hub, secretStore)
	// Attach the API's Prometheus metric set (F-20) so the UI HTTP surface
	// keeps the live WebSocket client gauge (cdrom_api_ws_clients) current.
	apiServer.SetMetrics(apiMetrics)
	// Attach the API's configuration + operational logger (F-21.5.1): the
	// system-default refresh interval and the global periodic-refresh
	// override gate feed the cadence resolution; the logger feeds the
	// background source-refresh loop.
	apiServer.SetConfig(cfg)
	apiServer.SetLogger(logger)
	// Boot the leader-gated periodic source-refresh loop (F-21.5.3): exactly
	// one API replica leads (a named lease on the Database service) and syncs
	// each externally-sourced pipeline at its effective cadence.
	apiServer.StartSourceRefreshLoop(ctx)

	// Role-based access control (F-14). When authentication is enabled the API
	// enforces RBAC: a request is allowed only if the authenticated
	// principal's roles grant the required permission (with a scope that
	// covers the target resource). The engine reads the role catalog from the
	// Database service and caches it locally, invalidating the cache when a
	// role_change event arrives on the shared event log (F-23), so a role or
	// binding change takes effect on this replica without a restart. The same
	// engine instance is shared by the HTTP server (which enforces it) and the
	// gRPC server's tail loop (which invalidates it). When authentication is
	// disabled the API is open (requests act as a synthetic admin) and RBAC is
	// not enforced.
	var authzEngine *authz.Engine
	if authBundle.Enabled() {
		authzEngine = authz.New(api.NewDBRoleSource(clients.Database))
		apiServer.SetAuthz(authzEngine, true)
	}
	if cfg.Auth.UserPassEnabled {
		// Login tokens are stamped for the built-in IdP provider (auth.idp):
		// its issuer (falling back to the default IdP address) and its
		// audience (token_audience when set, else client_id) are passed to
		// the IdP so a login token is stamped with an issuer/audience the
		// API's verifier will accept.
		idpBase := cfg.Auth.IdP.Issuer
		if idpBase == "" {
			idpBase = config.DefaultIdPAddress
		}
		audience := cfg.Auth.IdP.TokenAudience
		if audience == "" {
			audience = cfg.Auth.IdP.ClientID
		}
		apiServer.SetUserPassClient(api.NewUserPassClient(idpClient, audience, idpBase))
	}
	// The agent-credential management surface (F-30.2) is ALWAYS wired when the
	// IdP is reachable: it is a management capability, not an opt-in auth
	// mechanic, so it needs no enable flag.
	apiServer.SetAgentCredentialClient(api.NewAgentCredentialClient(idpClient))

	// API-key authentication (F-25). When enabled the API attaches a proxy
	// client to the IdP so the UI can manage API keys (the real logic — key
	// generation, hashing, verification, and lockout — lives in the IdP), and
	// the auth middleware accepts `Authorization: Bearer <username>:<apikey>`
	// credentials in place of a JWT. The pepper, failure threshold, and
	// lockout duration come from the API's auth.api_key config and are supplied
	// to the IdP on each operation.
	if cfg.Auth.APIKey.Enabled {
		apiKeyClient := api.NewAPIKeyClient(idpClient, cfg.Auth.APIKey.Pepper, cfg.Auth.APIKey.MaxFailures, cfg.Auth.APIKey.LockoutDuration)
		apiServer.SetAPIKeyClient(apiKeyClient)
		authBundle.SetAPIKeyVerifier(api.NewAPIKeyVerifier(apiKeyClient), true)
	}

	// Service-account authentication (F-26). When enabled the API attaches a
	// proxy client to the IdP so the UI can manage service accounts (the real
	// logic — key generation, salted hashing, verification, and lockout —
	// lives in the IdP), and the auth middleware accepts
	// `Authorization: Bearer <login-name>:cdrom-sa-…` credentials in place of
	// a JWT. The pepper, failure threshold, and lockout duration come from the
	// API's auth.service_account config and are supplied to the IdP on each
	// operation.
	if cfg.Auth.ServiceAccount.Enabled {
		if cfg.Auth.ServiceAccount.Pepper == "" {
			logger.Error("================================================================")
			logger.Error("SECURITY WARNING: NO SERVICE-ACCOUNT KEY PEPPER IS CONFIGURED")
			logger.Error("================================================================")
			logger.Error("Service-account keys are Argon2ID-encoded without a pepper.")
			logger.Error("A pepper (prepended to the KDF input) defends a database")
			logger.Error("leak from revealing usable keys. Set")
			logger.Error("CDROM_AUTH_SERVICEACCOUNT_PEPPER (or the")
			logger.Error("'auth.service_account.pepper' config) to a long random secret")
			logger.Error("before running in production.")
			logger.Error("================================================================")
		}
		serviceAccountClient := api.NewServiceAccountClient(idpClient, cfg.Auth.ServiceAccount.Pepper, cfg.Auth.ServiceAccount.MaxFailures, cfg.Auth.ServiceAccount.LockoutDuration)
		apiServer.SetServiceAccountClient(serviceAccountClient)
		authBundle.SetServiceAccountVerifier(api.NewServiceAccountVerifier(serviceAccountClient), true)
	}

	// SCIM key pool (F-28.2): the bounded set of keys that authenticate the
	// corporate SCIM connector against the IdP's /scim/v2 surface. The data
	// plane speaks to the Database service (rows + pool semantics: cap, CAS,
	// prune horizon, bundling); only DERIVATION detours to the IdP, the sole
	// pepper-touching site (it draws the plaintext and computes the Argon2ID
	// encoding; the pepper never leaves the IdP). The API is a thin
	// coordinator: it displays the plaintext exactly once (the 201) and never
	// persists it. Wired unconditionally — the pool is orthogonal to the
	// OIDC/API-key/service-account switches (managers reach it with a normal
	// UI credential holding the scim-keys.* permissions).
	apiServer.SetScimKeyClient(api.NewScimKeyClient(clients.Database, idpClient))
	// SCIM mapping groups (F-28.5): named group→role translation sets
	// attached to SCIM keys; data plane over the Database service.
	apiServer.SetScimMappingGroupClient(api.NewScimMappingGroupClient(clients.Database))

	// System info (F-28.4 Slice 4): the API's GET /api/system/info reads the
	// IdP's enablement flags through DescribeSystem (lazy dial — a down IdP
	// yields a null segment, never a failed endpoint).
	apiServer.SetIdPSystemDescriber(idpClient)

	// Groups (F-28.5 Slice 4): the read-only /api/groups admin surface
	// bridges to the IdP's enriched group-detail RPCs (the IdP is the group
	// directory's home; a down IdP degrades the endpoints to 503).
	apiServer.SetGroupDetailsService(idpClient)

	// The API's HTTP handler, wrapped by the auth middleware (which verifies
	// the Bearer token when auth is enabled). The /api/auth/oidc discovery
	// endpoint is registered on a parent mux so it is reachable without a
	// token — a client needs it to start the sign-in flow. Go's ServeMux
	// prefers the more specific /api/auth/oidc pattern over the /api/ subtree
	// handler. When username/password auth is enabled the sign-in entry points
	// (/api/login, /api/register) are exempted from the token check so they
	// stay reachable without a token.
	// GET /api/system/info is ALWAYS exempt (unauthenticated by design — the
	// UI reads it before it holds a token; it is a non-secret whitelist).
	exempt := []string{"/api/system/info"}
	if cfg.Auth.UserPassEnabled {
		exempt = append(exempt, "/api/login", "/api/register", "/api/refresh")
	}
	// The agent self-service renew endpoint judges its own Bearer credential
	// (JWKS + row liveness, bound to the path) in the handler — a machine
	// credential is not a human OIDC token, so the middleware must not 401
	// it first. The handler falls back to agents.can-manage for humans.
	exempt = append(exempt, "/api/agents/*/credentials/*/renew")
	// The UI HTTP surface's metrics (F-20): the request/duration middleware
	// wraps the inner mux (inside auth, so it observes authenticated requests
	// and counts a 403 as a "forbidden" auth failure), and the auth-failure
	// middleware wraps the auth middleware (outside it, so it counts the 401
	// the auth middleware returns for a missing or invalid token).
	inner := apiServer.Handler()
	if apiMetrics != nil {
		inner = apiMetrics.Middleware(inner)
	}
	// Observe the authenticated principal's token claims (F-27): record them
	// in the Database service so approval groups with a claim derivation can
	// compute their effective membership at decision time. Wraps the INNER
	// handler (inside the auth middleware) so it sees the verified user.
	inner = api.WrapClaimObserver(inner, apiServer)
	apiHandler := authBundle.MiddlewareExempt(inner, exempt...)
	if apiMetrics != nil {
		apiHandler = apiMetrics.AuthFailureMiddleware(apiHandler)
	}
	mux := http.NewServeMux()
	mux.Handle("/api/", apiHandler)
	mux.HandleFunc("GET /api/auth/oidc", authBundle.ServeDiscovery)
	mux.HandleFunc("POST /api/auth/exchange", authBundle.ServeExchange)
	mux.HandleFunc("POST /api/auth/refresh", authBundle.ServeRefresh)

	// HTTP server (UI).
	httpSrv := &http.Server{Addr: httpAddr, Handler: mux}
	go func() {
		logger.Info("cdrom api http starting", "addr", httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http serve", "err", err)
		}
	}()

	// Job-token auth for the gRPC surface (agents, workers). Disabled by
	// default; when enabled the API mints job tokens via the IdP (the only
	// caller of its job-token endpoint, authenticated with its mTLS client
	// certificate) and verifies them on job-scoped calls. It performs OIDC
	// discovery against the IdP.
	var jobAuth *api.JobTokenAuth
	if cfg.GRPCAuth.Enabled {
		jobAuth, err = api.NewJobTokenAuth(ctx, cfg.GRPCAuth, idpHTTPClient, idpClient, logger)
		if err != nil {
			logger.Error("grpc_auth: init", "err", err)
			os.Exit(1)
		}
	}

	// Agent-credential verification (F-30.2 Slice 3 + F-30.3 S2): the SAME
	// verifier backs (a) the renew endpoint's SELF-SERVICE arm (an agent
	// renews its own credential by presenting it as the Bearer token) and
	// (b) the GUARDS on the target-surface identity verbs (register /
	// deregister / heartbeat / poll / watch-open). It shares the job-token
	// auth's IdP address + audiences (the same JWKS, the same audience
	// contract) and performs OIDC discovery against the IdP. Wired only when
	// the IdP is reachable (above); otherwise the self-service arm is inert
	// (admins renew via agents.can-manage) AND the identity guards are no-ops
	// (the disabled posture).
	var acv *api.AgentCredentialVerifier
	if idpClient != nil {
		// Discovery base: the explicit grpc_auth.idp_addr when set, else the
		// DEFAULT IdP ADDRESS (house fallback, cf. the user-pass wiring) with
		// the SCHEME taken from the mesh: under mTLS (a CA configured) the IdP
		// multiplexes TLS onto its OIDC surface, so discovery speaks https.
		acCfg := cfg.GRPCAuth
		if acCfg.IdPAddress == "" {
			prefix := "http"
			if cfg.TLS.Enabled() {
				prefix = "https"
			}
			acCfg.IdPAddress = prefix + "://" + config.DefaultIdPAddress
		}
		// ASSIGN (not declare) into the outer acv: the gRPC server installation
		// BELOW reads the outer variable.
		acv, err = api.NewAgentCredentialVerifier(ctx, acCfg, idpHTTPClient, clients.Database, logger)
		if err != nil {
			// DEGRADE, don't DIE: the self-service arm is a CONVENIENCE atop
			// the RBAC arm (administrators renew via agents.can-manage), so a
			// discovery hiccup narrows the surface rather than taking the API
			// offline. (F-30.3 makes the credential MANDATORY on the target
			// legs — that is when a broken verifier becomes fatal.)
			logger.Warn("agent_credential_verifier: init failed; the renew endpoint's self-service arm is inert",
				"err", err)
		}
		if acv != nil {
			apiServer.SetAgentCredentialVerifier(acv)
		}
	}

	// gRPC server (agents, workers, scheduler). F-30.3: the API's gRPC leg is
	// the RELAXED target stance — TLS-with-server-verification; targets
	// connect WITHOUT a client certificate and authenticate with the BEARER
	// agent credential (the identity guarantee is the credential, not the
	// cipher suite). Internal mesh peers still present certificates (verified
	// against the shared CA). The pre-F-30.3 full-mTLS stance on this leg is
	// gone (no backwards compatibility).
	creds, err := grpcutil.ServerCredsRelaxed(cfg.TLS)
	if err != nil {
		logger.Error("tls: server creds", "err", err)
		os.Exit(1)
	}
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		logger.Error("listen", "addr", grpcAddr, "err", err)
		os.Exit(1)
	}
	grpcSrvOpts := []grpc.ServerOption{grpc.Creds(creds)}
	if apiStatsHandler != nil {
		grpcSrvOpts = append(grpcSrvOpts, grpc.StatsHandler(apiStatsHandler))
	}
	grpcSrv := grpc.NewServer(grpcSrvOpts...)
	grpcServer := api.NewGRPCServer(clients.Database, clients.Artifacts, hub, jobAuth, secretStore, logger)
	// Share the authorization engine (F-14) with the gRPC server's event-log
	// tail loop so a role_change event invalidates this replica's cache (the
	// same instance the HTTP server enforces).
	if authzEngine != nil {
		grpcServer.SetAuthz(authzEngine)
	}
	// F-30.3 S2: install the agent-credential verifier on the gRPC surface —
	// the identity verbs REQUIRE the credential (UNAUTHENTICATED when absent
	// or invalid; PERMISSION_DENIED when the claimed name/group disagrees).
	// Nil (IdP unwired) = the guards are no-ops (disabled posture).
	grpcServer.SetAgentCredentialVerifier(acv)
	// Attach the API's Prometheus metric set (F-20) so the gRPC surface
	// records job status, log bytes, token minting, secret decryption,
	// notifications, artifact bytes, the agent hub, and the event-log lag.
	grpcServer.SetMetrics(apiMetrics)

	// Notifications (F-18): the API is the only component that sends an email
	// (SMTP) or performs a webhook's HTTP request. The email step handler on an
	// execution target renders the step's fields and asks the API to send; the
	// API supplies the sender and the SMTP server. The webhook step handler
	// likewise renders the step's fields and the API performs the request
	// within the configured response-timeout bounds. The webhook client carries
	// no global timeout (each request is bounded by its own clamped timeout);
	// it verifies a webhook's TLS certificate against the system store plus the
	// shared CA, and when TLS is configured it presents the API's client
	// certificate.
	grpcServer.SetEmailConfig(cfg.Email)
	grpcServer.SetWebhookConfig(cfg.Webhook)
	// Restoration (F-22): the gRPC surface mediates the ARMed rollback door
	// (a rollback step handler's InitiateRestore) — it needs the scheduler
	// client to spawn resumption runs and the rollback config (cooldown).
	grpcServer.SetSchedulerClient(clients.Scheduler)
	grpcServer.SetRollbackConfig(cfg.Rollback)
	webhookClient, err := webhook.NewClient(cfg.TLS)
	if err != nil {
		logger.Error("webhook: http client", "err", err)
		os.Exit(1)
	}
	grpcServer.SetWebhookClient(webhookClient)

	// The audit log (F-15): an append-only record of significant actions (who
	// did what, when, from where, with what outcome, and what changed). Each
	// audited action is recorded both to a local audit log file (separate from
	// the process's default log; stdout when the configured path is "-") and
	// to the shared audit log in the database (the queryable, cross-replica
	// store the UI reads via GET /api/audit). The same recorder is attached to
	// both the HTTP server (UI-facing actions) and the gRPC server (agent
	// lifecycle, job status reports, token exchanges). Old database entries
	// are pruned by age on a schedule (audit.retention / audit.prune_interval).
	auditRecorder, err := api.NewAuditRecorder(cfg.Audit, clients.Database, logger)
	if err != nil {
		logger.Error("audit: init", "err", err)
		os.Exit(1)
	}
	apiServer.SetAudit(auditRecorder)
	grpcServer.SetAudit(auditRecorder)
	// Prune the database's audit log of entries older than the retention, on
	// a schedule, so the table does not grow without bound. It runs until the
	// gRPC server shuts down (signal received).
	auditRecorder.StartPruning(ctx, cfg.Audit.EffectiveRetention(), cfg.Audit.EffectivePruneInterval())
	defer func() { _ = auditRecorder.Close() }()

	// Physically delete SCIM key rows whose revocation is older than the 24 h
	// reinstate window (F-28.2), on an approximately hourly sweep started
	// alongside the audit pruner. The audit trail retains the revocations, so
	// deletion costs no accountability.
	apiServer.StartScimKeyPruning(ctx, time.Hour)

	apipb.RegisterAPIServer(grpcSrv, grpcServer)

	// Event-log tail loop (F-23): tails the shared event log and fans new
	// events out to this pod's local agents and UI clients, so a job
	// published by any pod reaches the agents this pod holds streams for. It
	// also flushes this pod's coalesced job_log_updated events to the shared
	// log. It runs until the gRPC server shuts down (signal received).
	tailCtx, stopTail := context.WithCancel(ctx)
	grpcServer.StartEventLogTail(tailCtx)

	logger.Info("cdrom api starting", "grpc", grpcAddr, "http", httpAddr,
		"db", cfg.DBAddress, "scheduler", cfg.SchedulerAddress, "artifacts", cfg.ArtifactsAddress,
		"auth", authBundle.Enabled(), "grpc_auth", jobAuth.Enabled())
	if err := grpcutil.Serve(lis, grpcSrv, logger); err != nil {
		logger.Error("serve", "err", err)
		os.Exit(1)
	}
	// gRPC server shut down (signal received); stop the tail loop and the
	// HTTP server too.
	stopTail()
	_ = httpSrv.Shutdown(context.Background())
}

// dbNonceSource adapts the Database service's NextSecretNonce RPC to the
// secrets.NonceSource interface (F-12). Every API replica draws its per-
// encryption nonce from this single shared counter, so no two encryptions —
// even across replicas — ever reuse a nonce.
type dbNonceSource struct {
	db dbpb.DatabaseClient
}

func (n *dbNonceSource) NextNonce(ctx context.Context) (uint64, error) {
	resp, err := n.db.NextSecretNonce(ctx, &dbpb.NextSecretNonceRequest{})
	if err != nil {
		return 0, err
	}
	return uint64(resp.GetNonce()), nil
}
