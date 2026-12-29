package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/smtp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gomarkdown/markdown"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"

	"cdrom/internal/audit"
	"cdrom/internal/authz"
	"cdrom/internal/config"
	"cdrom/internal/executor"
	apipb "cdrom/internal/gen/cdrom/api/v1"
	artifactspb "cdrom/internal/gen/cdrom/artifacts/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
	schedpb "cdrom/internal/gen/cdrom/scheduler/v1"
	"cdrom/internal/metrics"
	"cdrom/internal/secrets"
)

// heartbeatInterval is the recommended agent heartbeat cadence.
const heartbeatInterval = 10 * time.Second

// nameLeaseLivenessWindow is the liveness window of an agent name's SHARED
// lease (F-31 §4, HA): an incarnation may take over the name's lease once
// the current holder's last renewal is older than this. Three heartbeat
// intervals (30 s) comfortably exceeds the beat cadence (plus jitter) while
// staying short enough that a genuine crash releases its name within a
// minute. Deliberately conservative toward ALLOWING takeover: refusing a
// rightful successor stalls its boot (loud, recoverable on the next retry);
// admitting a thief degrades to today's benign twin behavior (both halves
// hold the same credential — the system cannot cryptographically distinguish
// them, so the cure is policy, not stronger signing).
const nameLeaseLivenessWindow = 3 * heartbeatInterval

// nameLeaseTTLBudget is the name lease's TTL backstop (F-31 §4, HA): ownership
// lapses after this if the holder stops renewing altogether (halted process,
// partition). Generous (hours): the liveness window is the OPERATIONAL
// detector; the backstop only bounds pathological drift.
const nameLeaseTTLBudget = 24 * time.Hour

// nameStealStalenessMargin is the LEGACY (pre-incarnation) contact-clock
// margin kept for registrants that present no incarnation (F-31 §4): the
// pod-local judgment, single-pod deployments. Incarnated registrants are
// adjudicated by the shared name lease (nameLeaseLivenessWindow).
const nameStealStalenessMargin = 3 * heartbeatInterval

// assignmentQueueSize bounds how many assignments can be queued for an agent
// between deliveries.
const assignmentQueueSize = 64

// maxLogChunkSize bounds a single streamed log chunk to keep memory bounded.
const maxLogChunkSize = 4 << 20 // 4 MiB

// jobLogName is the name of the combined per-job log file (the concatenation
// of every step's output, in order). Per-step logs are named step-<n>.log.
const jobLogName = "job.log"

// sanitizeLogSegment reduces an arbitrary string (an agent name, a step name)
// to a safe log-file NAME SEGMENT: letters, digits, '.', '_', '-' only (other
// runes become '_'), capped in length. Log names feed the storage_records
// unique coordinate and the UI's file tabs, so they must stay predictable and
// free of path/hostile characters.
func sanitizeLogSegment(s string) string {
	const maxLen = 64
	if len(s) > maxLen {
		s = s[:maxLen]
	}
	out := []byte(s)
	for i, c := range out {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '.', c == '_', c == '-':
		default:
			out[i] = '_'
		}
	}
	return string(out)
}

// agentScopedLogNames returns the (combined, per-step) log NAMES a chunk from
// the named agent is persisted under (F-02 log separation): a fan-out job
// runs on every agent of its group, and each agent's output gets its OWN
// records so the per-agent output stays separable instead of blending into
// one undifferentiated torrent — the combined log is "<job>.log.<agent>" and
// the step log "<step>.<agent>.log". An EMPTY agent name (a legacy target,
// or an anonymous producer) falls back to the job-level names ("job.log",
// "<step>.log") exactly as before. The archive-on-rerun mechanism (F-04 log
// history) seals and suffixes these names like any other log record, so
// per-agent logs participate in the attempt history for free.
func agentScopedLogNames(agentName, stepName string) (combined string, step string) {
	if agentName == "" {
		return jobLogName, stepName + ".log"
	}
	segment := sanitizeLogSegment(agentName)
	return jobLogName + "." + segment, stepName + "." + segment + ".log"
}

// logTimestampLayout is the persisted per-line timestamp format: RFC3339 with
// MILLSECOND precision (millisecond granularity is the finest a wall-clock
// log earns its keep at; microseconds would widen every line for no human
// benefit). UTC everywhere internally (house rule) — the UI renders it.
// The stamp is followed by a " │ " separator (space, pipe, space) so the
// timestamp reads as a distinct gutter column from the log text at a glance
// — a bare space blends the two together in a mono pane.
const logTimestampLayout = "2006-01-02T15:04:05.000Z"

// stampLogLines prepends an RFC3339-millis timestamp + " │ " separator to
// every LINE of a log chunk, so the persisted log is self-describing about
// WHEN each line was produced (the UI's timestamps toggle is then a pure
// client-side strip/reveal of the prefix). Chunk-boundary care:
//   - a chunk that OPENS mid-line (does not start at a line boundary) does
//     NOT stamp its first fragment — it is the TAIL of the previous chunk's
//     last line, which was already stamped when that chunk was persisted;
//   - a chunk that ends WITHOUT a newline leaves its final fragment unstamped
//     (it may be completed by the next chunk); the NEXT chunk stamps it when
//     its terminating newline arrives.
//
// Because a chunk's fragments may be stamped at DIFFERENT instants (the
// target batches output; the API stamps on arrival), the stamping state is
// PER LOG BLOB: the caller threads a *logLineStamper (keyed by the log's
// name) through the stream, so a blob's line-boundary awareness survives
// chunk boundaries. emittedAt is the target's emission time for the chunk
// (zero → the API's receipt time).
func stampLogLines(st *logLineStamper, data []byte, emittedAt time.Time) []byte {
	if emittedAt.IsZero() {
		emittedAt = time.Now().UTC()
	}
	prefix := emittedAt.UTC().Format(logTimestampLayout) + " │ "
	out := make([]byte, 0, len(data)+len(prefix)*(bytes.Count(data, nl)+1))
	for len(data) > 0 {
		idx := bytes.IndexByte(data, nl[0])
		if idx < 0 {
			// No newline in the remainder: stamp it only when it BEGINS at a
			// line boundary (otherwise it is a continuation fragment). Whether
			// stamped or not, the blob is LEFT mid-line: the next chunk's
			// fragment continues THIS line and must not earn a second stamp.
			if st.atLineStart {
				out = append(out, prefix...)
				st.atLineStart = false
			}
			out = append(out, data...)
			break
		}
		line := data[:idx+1] // include the newline
		if st.atLineStart {
			out = append(out, prefix...)
		}
		out = append(out, line...)
		data = data[idx+1:]
		st.atLineStart = true
	}
	return out
}

// logLineStamper tracks a log blob's line-boundary state ACROSS chunks (a
// chunk may split a line in half; only the fragment that BEGINNS a line earns
// a stamp). One stamper per (job, log name), guarded by the server mutex.
type logLineStamper struct {
	atLineStart bool
}

// nl is the line-feed byte scanned by stampLogLines.
var nl = []byte{'\n'}

// appendLogAttempts and appendLogRetryDelay bound how long the API keeps
// retrying a single log chunk against the artifacts service before giving up
// (and dropping the chunk). The gRPC channel to the artifacts service
// reconnects on its own, so a brief outage (a pod restart or scale event) is
// ridden out: the chunk is retried until the channel recovers, then persisted.
// If the outage outlasts the budget the chunk is dropped and the stream
// continues, so a slow or down artifacts service never blocks or tears down a
// target's log stream. They are variables (not constants) so tests can
// shorten the budget.
var (
	appendLogAttempts   = 20
	appendLogRetryDelay = 500 * time.Millisecond
)

// GRPCServer implements the cdrom.api.v1.API gRPC service. It is the
// control-plane hub that long-lived agents and ephemeral workers talk to: it
// holds the agents' WatchJobs streams, relays job assignments pushed by the
// scheduler (DispatchJob), and proxies artifact traffic to the artifacts
// service. Execution targets never talk to the scheduler, database, or
// artifacts services directly.
//
// For high availability (F-23) the server also runs an event-log tail loop
// (StartEventLogTail): it tails the shared event log and fans events out to
// its local agents and UI clients, so a job published by any pod reaches the
// agents this pod holds streams for. The fields below back that loop.
type GRPCServer struct {
	apipb.UnimplementedAPIServer
	db        dbpb.DatabaseClient
	artifacts artifactspb.ArtifactsClient
	logger    *slog.Logger
	hub       *EventHub
	jobAuth   *JobTokenAuth
	// resolver translates (namespace, name) to storage_object records and
	// drives the blob service by uid (F-21.6 storage redesign). Installed via
	// SetResolver; nil in legacy tests that do not exercise the translated
	// paths (those fail with Unavailable, mirroring the db-absent posture).
	resolver *fileResolver
	// secretStore decrypts a job's stored secret ciphertexts into plaintext
	// when the API hands the job to an execution target (F-12), and redacts
	// the plaintext from streamed job logs before they are persisted or fanned
	// out. It is nil only in tests that do not configure a store; in
	// production the built-in AES store is always available. A job whose
	// pipeline has no secrets needs no store.
	secretStore secrets.Store
	// authz is the shared authorization engine (F-14, RBAC). The HTTP server
	// uses it to enforce role-based access; the gRPC server's event-log tail
	// loop uses it to invalidate its cache when a role_change event arrives
	// (F-23), so a role or binding change takes effect on this replica without
	// a restart. It is the same engine instance the HTTP server holds.
	authz *authz.Engine

	mu       sync.Mutex
	live     map[string]*liveAgent // agent name -> live agent
	watchers map[string]chan *apipb.WatchMessage
	// streamGen counts the WatchJobs streams opened per agent name (monotonic,
	// guarded by mu). It makes the registry TAKEOVER-SAFE: a departing stream
	// prunes the live entry only while it still owns the name's generation, so
	// a superseding stream's install is never erased by the stream it replaced
	// (that erasure silenced every push path — the 2026-12-18 incident).
	streamGen map[string]int64

	// tailCursor is this pod's position in the shared event log (the last
	// event id it has fanned out). It is per-pod: each pod tails independently
	// and fans out to its own local agents/UI.
	tailCursor atomic.Int64
	// logCursors tracks, per (jobID|log), the byte offset this pod has already
	// range-read for cross-pod near-live logs (F-23).
	logCursors map[string]int64
	// coalescer coalesces job_log_updated events so the event log stays lean
	// when a job produces many log chunks in a short time (F-23).
	coalescer *logCoalescer
	// published tracks event ids this pod published itself, so the tail loop
	// does not re-publish them to the local EventHub (the pod already published
	// them directly when it observed the state change).
	publishedMu sync.Mutex
	published   map[int64]struct{}

	// audit records an audit event (F-15) for each audited action the gRPC
	// surface handles (agent lifecycle, job status reports, token exchanges).
	// It is nil when the audit log is not configured (or in tests), in which
	// case no audit events are recorded on the gRPC surface.
	audit *audit.Recorder
	// logUids caches, per (jobID|logName), the uid of the log's blob (F-21.6
	// storage redesign): a job's log stream appends MANY chunks per log file,
	// so establishing the uid once (ensureLog) spares the hot path a database
	// round trip per chunk. Entries are evicted when the job reaches a
	// terminal state (finalizeJobLogs) — a job's logs are sealed at that
	// point, so caching them forever would leak memory across a fleet's
	// worth of finished jobs.
	logUidsMu sync.Mutex
	logUids   map[string]string
	// metrics records the API's Prometheus metrics (F-20) at the gRPC surface's
	// hot spots (job status, log bytes, token minting, secret decryption,
	// notifications, artifact bytes, agent hub, event-log lag). It is nil
	// when metrics are disabled, in which case all recording is a no-op.
	metrics *metrics.APIMetrics

	// email and webhook back the notification step handlers (F-18): the API is
	// the only component that sends an email (SMTP) or performs a webhook's
	// HTTP request. email is the API's SMTP configuration (a zero value means
	// no email server is configured, so an email step fails with a clear
	// error); webhook holds the response-timeout bounds, and webhookClient is
	// the HTTP client the API uses to send webhooks (it carries no global
	// timeout — each request is bounded by its own clamped timeout).
	email         config.EmailConfig
	webhook       config.WebhookConfig
	webhookClient *http.Client

	// scheduler and rollbackCfg back the restoration (rollback) mediation
	// (F-22): InitiateRestore (called by a rollback step handler, presenting
	// the job's own token) validates the caller, applies the guards (no
	// re-arm, cooldown), finds the anchor, and asks the SCHEDULER to spawn the
	// resumption run. scheduler is installed via SetSchedulerClient (nil in
	// tests that do not exercise restoration); rollbackCfg holds the cooldown
	// (zero value → the config default).
	scheduler   schedpb.SchedulerClient
	rollbackCfg config.RollbackConfig

	// agentCred verifies the AGENT CREDENTIAL (F-30.3) presented on the
	// target-surface identity verbs (Register/Deregister/Heartbeat/
	// ListPendingJobs/WatchJobs-open). Nil = the enforcement is OFF (the
	// guards are no-ops — the disabled posture); installed by cmd/api when
	// the IdP is reachable. Orthogonal to jobAuth: job tokens authorize
	// JOB-SCOPE verbs; the agent credential authorizes WHO the caller is.
	agentCred *AgentCredentialVerifier
}

// liveAgent is an agent with an open WatchJobs stream.
type liveAgent struct {
	name  string
	group string
	// environments are the environments the agent belongs to (F-17); a job
	// that targets an environment is dispatched to the live agents that
	// registered it.
	environments []string
	// labels are the agent's labels (F-29); a job dispatched to the agent merges
	// them into the job's execution's label set.
	labels   map[string]string
	address  string
	lastSeen time.Time
	// lostCredSince is when the agent's heartbeat began FAILING the
	// credential check (F-30.3 S3); zero = the credential is sound. Sustained
	// failure past the grace window tears down the watch stream.
	lostCredSince time.Time
	// seizedSince is when the agent's heartbeat began revealing that its
	// name's lease is HELD BY ANOTHER INCARNATION (F-31 §4, HA); zero = the
	// lease is sound. Sustained revelations past the grace window tear down
	// the watch stream (the agent re-registers to contest the name).
	seizedSince time.Time
}

// NewGRPCServer creates the API gRPC service. db is the client for the
// Database Service (which owns all durable state); artifacts is the client
// for the Artifacts service (proxied to execution targets); hub is the event
// hub that backs the /api/ws WebSocket endpoint (may be nil); jobAuth verifies
// and mints the job tokens handed to execution targets (may be nil to disable
// job-token auth); secretStore decrypts a job's stored secret ciphertexts into
// plaintext at dispatch and redacts them from streamed logs (F-12, may be nil
// in tests that do not configure a store); logger is the logger (defaults to
// slog.Default()).
func NewGRPCServer(db dbpb.DatabaseClient, artifacts artifactspb.ArtifactsClient, hub *EventHub, jobAuth *JobTokenAuth, secretStore secrets.Store, logger *slog.Logger) *GRPCServer {
	if logger == nil {
		logger = slog.Default()
	}
	return &GRPCServer{
		db:          db,
		artifacts:   artifacts,
		hub:         hub,
		jobAuth:     jobAuth,
		secretStore: secretStore,
		logger:      logger,
		live:        make(map[string]*liveAgent),
		watchers:    make(map[string]chan *apipb.WatchMessage),
		streamGen:   make(map[string]int64),
		logCursors:  make(map[string]int64),
		coalescer:   newLogCoalescer(logCoalesceWindow),
		published:   make(map[int64]struct{}),
		logUids:     make(map[string]string),
		// The (namespace, name) <-> storage_object bridge (F-21.6 storage
		// redesign), wired from the clients at construction — the SAME
		// instance family the HTTP face uses (each face builds its own over
		// the shared clients; both translate identically).
		resolver: NewFileResolver(db, artifacts),
	}
}

// SetAuthz attaches the shared authorization engine (F-14, RBAC). The
// event-log tail loop uses it to invalidate the engine's cache when a
// role_change event arrives (F-23), so a role or binding change takes effect
// on this replica without a restart. It is the same engine instance the HTTP
// server uses.
func (s *GRPCServer) SetAuthz(e *authz.Engine) {
	s.authz = e
}

// SetAgentCredentialVerifier installs the agent-credential verifier (F-30.3
// S2) that guards the target-surface identity verbs. When nil (unset) the
// guards are no-ops — the DISABLED posture (local dev without an IdP).
func (s *GRPCServer) SetAgentCredentialVerifier(v *AgentCredentialVerifier) {
	s.agentCred = v
}

// requireAgentCredential enforces the agent credential on an identity verb
// (F-30.3 S2): the caller must present a BEARER agent credential that
// verifies (signature vs the IdP's JWKS + row liveness, cached) AND — when
// the verb CLAIMS an agent name (register / heartbeat / watch-open) — the
// credential's bound name must EQUAL the claim (REGISTRATION BINDING: a
// stolen credential cannot masquerade as a different agent). Denied
// credentials are UNAUTHENTICATED; a name mismatch is PERMISSION_DENIED.
// A no-op when the verifier is not installed (disabled posture).
func (s *GRPCServer) requireAgentCredential(ctx context.Context, claimedName string) error {
	if s.agentCred == nil {
		return nil
	}
	tok := bearerToken(ctx)
	if tok == "" {
		return status.Error(codes.Unauthenticated, "agent credential is required")
	}
	_, name, err := s.agentCred.Verify(ctx, tok)
	if err != nil {
		return status.Error(codes.Unauthenticated, err.Error())
	}
	if claimedName != "" && name != claimedName {
		return status.Error(codes.PermissionDenied, "agent credential is bound to "+name+", not "+claimedName)
	}
	return nil
}

// bindAgentIdentity enforces the agent credential on a verb that CLAIMS AN
// ATTRIBUTUTE RATHER THAN A NAME (ListPendingJobs claims the caller's GROUP):
// the credential verifies, the credential's agent EXISTS (registered), and
// its STORED group equals the claim — a credential cannot poll another
// group's queue. Denied credentials are UNAUTHENTICATED; mismatches are
// PERMISSION_DENIED. A no-op when the verifier is not installed.
// bindAgentIdentity verifies the caller's agent credential and binds the
// claimed group to the credential holder's REGISTERED group (a credential
// cannot poll another group's queue). It returns the holder's registered
// AGENT NAME so callers can lease-check the NAME (F-31 §4) — never the
// group: a group is SHARED by every agent in it, so a group-keyed lease
// would let whichever incarnation grabbed it first block every sibling
// from polling forever (the witnessed fan-out starvation: one agent held
// the "default" group lease, the other could never draw work). The empty
// return with nil error is the disabled posture (no verifier installed).
func (s *GRPCServer) bindAgentIdentity(ctx context.Context, claimedGroup string) (string, error) {
	if s.agentCred == nil {
		return "", nil
	}
	tok := bearerToken(ctx)
	if tok == "" {
		return "", status.Error(codes.Unauthenticated, "agent credential is required")
	}
	_, name, err := s.agentCred.Verify(ctx, tok)
	if err != nil {
		return "", status.Error(codes.Unauthenticated, err.Error())
	}
	if s.db == nil {
		return "", status.Error(codes.Unavailable, "database service is not configured")
	}
	ag, err := s.db.GetAgent(ctx, &dbpb.GetAgentRequest{Name: name})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return "", status.Error(codes.PermissionDenied, "agent "+name+" is not registered")
		}
		return "", status.Error(codes.Internal, err.Error())
	}
	if ag.GetGroup() != claimedGroup {
		return "", status.Error(codes.PermissionDenied, "requested group does not match the credential holder's group")
	}
	return name, nil
}

// SetResolver installs the (namespace, name) <-> storage_object bridge used
// by every translated artifact/log path (F-21.6 storage redesign). The HTTP
// face shares the SAME resolver instance (installed via Server.SetResolver).
func (s *GRPCServer) SetResolver(fr *fileResolver) {
	s.resolver = fr
}

// SetMetrics attaches the API's Prometheus metric set (F-20). When left nil
// (metrics disabled) all recording on the gRPC surface is a no-op.
func (s *GRPCServer) SetMetrics(m *metrics.APIMetrics) {
	s.metrics = m
}

// ---------------------------------------------------------------------------
// Agent lifecycle
// ---------------------------------------------------------------------------

// RegisterAgent persists the agent via the Database service and marks it
// live in memory.
func (s *GRPCServer) RegisterAgent(ctx context.Context, req *apipb.RegisterAgentRequest) (*apipb.Agent, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent name is required")
	}
	// F-30.3 S2: the presenter must HOLD THE CREDENTIAL BOUND TO THIS NAME
	// (registration binding — a stolen credential cannot masquerade as a
	// different agent).
	if err := s.requireAgentCredential(ctx, req.GetName()); err != nil {
		return nil, err
	}
	// F-31 §4 (HA): REFUSE TO STEAL A LIVE NAME. The name is the sole identity
	// axis (dispatch, credentials, attribution, barriers, metrics); two agents
	// claiming it concurrently destroy each other (merged forensics, conflicting
	// metric series, ambiguous dispatch). Exclusivity is adjudicated by a
	// SHARED name lease (Database service, the F-23 lease primitives): a fresh
	// incumbent (lease heartbeat younger than the liveness window) is refused
	// loudly at BOOT — visible here, not as downstream carnage — and the
	// adjudication spans EVERY API pod (a twin contacting a different pod is
	// refused too); a stale or free lease yields, and the REGISTRANT'S OWN
	// incarnation acquires it (the crash-recovery path: a fast restart
	// reclaims its own lease instantly). See assertNameOwnership.
	if err := s.assertNameOwnership(ctx, req.GetName(), req.GetIncarnation()); err != nil {
		return nil, err
	}
	registered, err := s.db.RegisterAgent(ctx, &dbpb.RegisterAgentRequest{
		Name:         req.GetName(),
		Group:        req.GetGroup(),
		Address:      req.GetAddress(),
		Environments: req.GetEnvironments(),
		Labels:       req.GetLabels(),
	})
	if err != nil {
		return nil, err
	}
	// F-30.4 slice 3 (item B): the BLIND AbandonAgentExecutions on
	// re-registration is RETIRED. The agent is now the ORACLE of its own
	// LINEAGE: a fresh instance ADOPTS its predecessors' running executions
	// (DiscoverAgentExecutions at boot) — adopting observation duty for each
	// (awaiting the worker's reconnect or the terminal report) — and fails
	// only what it chose not to adopt (ReportChildDeath / the adoption
	// sweep). Blindly burning the name's running executions on every
	// registration destroyed exactly the orphans the fresh instance existed
	// to adopt (and, with duplicate names, sabotaged siblings — F-31 §4).
	s.installLive(registered.GetName(), registered.GetGroup(), registered.GetEnvironments(), registered.GetLabels(), registered.GetAddress())
	s.logger.Info("api: agent registered", "agent", registered.GetName(), "group", registered.GetGroup())
	s.recordAuditGRPC(audit.Event{
		Action:     audit.ActionAgentRegister,
		TargetKind: audit.TargetAgent,
		TargetID:   registered.GetName(),
		TargetName: registered.GetName(),
		Outcome:    audit.OutcomeSuccess,
		NewValue:   auditJSON(map[string]any{"group": registered.GetGroup(), "address": registered.GetAddress()}),
	}, registered.GetName(), audit.ActorKindAgent, auditPeerAddr(ctx))
	s.publish(Event{Type: EventAgent, Agent: registered.GetName(), Group: registered.GetGroup(), Action: AgentRegistered})
	s.publishAgentEvent(ctx, registered.GetName(), registered.GetGroup(), AgentRegistered)
	s.updateAgentMetrics()
	return &apipb.Agent{
		Name:         registered.GetName(),
		Group:        registered.GetGroup(),
		Address:      registered.GetAddress(),
		Environments: registered.GetEnvironments(),
		Labels:       registered.GetLabels(),
		LastSeenAt:   registered.GetLastSeenAt(),
	}, nil
}

// assertNameOwnership enforces the F-31 §4 name-distinctness policy at the
// REGISTRATION EDGE. An incarnated registrant is adjudicated by the SHARED
// name lease (Database service, the F-23 lease primitives — HA-capable: the
// judgment spans every API pod): the registrant's incarnation ACQUIRES the
// lease (free, stale, or its own — the crash-recovery path, where a fast
// restart reclaims its own lease instantly); a lease held by ANOTHER live
// incarnation is refused — FailedPrecondition, naming the holder and the
// freshness evidence. A registrant with NO incarnation (legacy/pre-lease
// posture) falls back to the pod-local contact-clock judgment (kept for
// single-pod deployments and tests).
//
// Why the incarnation is the lease HOLDER (not the API pod, not the name):
// the incarnation is the agent's PERSISTENT identity across restarts (a
// uuid minted once, stored beside its credential file). Judging by pod would
// let a twin slip onto a different pod; judging by name alone would make a
// crash-restart fight its own ghost (the old process's lease looks "someone
// else's"). With the incarnation as holder, a restart re-acquires ITS OWN
// lease (CAS holder-match — instantaneous), while a twin (different
// incarnation, same credential — indistinguishable cryptographically, so
// policy is the cure) is refused fleet-wide. The data face is defended
// regardless by the unique ACTIVE-coordinate index (F-30.4 Slice 3).
func (s *GRPCServer) assertNameOwnership(ctx context.Context, name, incarnation string) error {
	if incarnation == "" {
		return s.assertNameContactClock(ctx, name)
	}
	if s.db == nil {
		return status.Error(codes.Unavailable, "database service is not configured")
	}
	resp, err := s.db.AcquireLease(ctx, &dbpb.AcquireLeaseRequest{
		Name:         nameLeaseName(name),
		Holder:       incarnation,
		Ttl:          durationpb.New(nameLeaseTTLBudget),
		HeartbeatTtl: durationpb.New(nameLeaseLivenessWindow),
	})
	if err != nil {
		return err
	}
	if resp.GetAcquired() {
		return nil
	}
	// Another incarnation holds a LIVE lease: refuse, evidencing the holder.
	var holder, sinceStr string
	if lease, gerr := s.db.GetLease(ctx, &dbpb.GetLeaseRequest{Name: nameLeaseName(name)}); gerr == nil {
		holder = lease.GetHolder()
		if lb := lease.GetLastHeartbeat(); lb != nil {
			sinceStr = time.Since(lb.AsTime()).Truncate(time.Second).String()
		}
	}
	s.logger.Warn("api: agent registration refused; name held by a live incarnation",
		"agent", name, "holder", holder, "since", sinceStr)
	s.recordAuditGRPC(audit.Event{
		Action:     audit.ActionAgentRegister,
		TargetKind: audit.TargetAgent,
		TargetID:   name,
		TargetName: name,
		Outcome:    audit.OutcomeFailure,
		OldValue:   auditJSON(map[string]any{"holder": holder, "held_since": sinceStr}),
	}, name, audit.ActorKindAgent, auditPeerAddr(ctx))
	return status.Errorf(codes.FailedPrecondition,
		"name %q is held by a live agent incarnation%s; steal protection is in effect — use a distinct agent name, or wait for the incumbent to go stale (%s)",
		name, holderSuffix(holder), nameLeaseLivenessWindow)
}

// assertNameContactClock is the LEGACY (pre-incarnation) name guard: a fresh
// pod-local entry (contacted less than nameStealStalenessMargin ago) refuses
// the registrant; absence or staleness yields. Consulted only when the
// registrant presents no incarnation (single-pod deployments, tests).
func (s *GRPCServer) assertNameContactClock(ctx context.Context, name string) error {
	s.mu.Lock()
	incumbent, ok := s.live[name]
	var fresh bool
	var elapsed time.Duration
	if ok {
		elapsed = time.Since(incumbent.lastSeen)
		fresh = elapsed < nameStealStalenessMargin
	}
	s.mu.Unlock()
	if !fresh {
		return nil
	}
	s.logger.Warn("api: agent registration refused; name held by a live agent",
		"agent", name, "since", elapsed.Round(time.Second).String())
	s.recordAuditGRPC(audit.Event{
		Action:     audit.ActionAgentRegister,
		TargetKind: audit.TargetAgent,
		TargetID:   name,
		TargetName: name,
		Outcome:    audit.OutcomeFailure,
		OldValue:   auditJSON(map[string]any{"held_since": elapsed.Round(time.Second).String()}),
	}, name, audit.ActorKindAgent, auditPeerAddr(ctx))
	return status.Errorf(codes.FailedPrecondition,
		"name %q is held by a live agent (last seen %s ago); steal protection is in effect — use a distinct agent name, or wait for the incumbent to go stale (%s)",
		name, elapsed.Round(time.Second), nameStealStalenessMargin)
}

// nameLeaseName namespaces an agent name into the shared lease table (the
// F-23 leases are generic named locks; the prefix keeps agent-name leases
// from colliding with operational lease names such as "scheduler").
func nameLeaseName(agentName string) string {
	return "agent-name:" + agentName
}

// holderSuffix renders the lease-holder fragment of a refusal message (""
// when the holder is unknown — the lease vanished between the acquire and
// the lookup).
func holderSuffix(holder string) string {
	if holder == "" {
		return ""
	}
	return " (incarnation " + holder + ")"
}

// renewNameLease renews the name's lease for the agent's incarnation (a
// heartbeat, F-31 §4). It returns (holds, err): holds=false (err=nil) means
// ANOTHER incarnation now holds a live lease — the caller's name was seized
// (the holder died and a rival reclaimed the stale lease, or a twin won the
// race). Renewal failures propagate as errors (transient DB trouble must not
// be confused with a seizure).
func (s *GRPCServer) renewNameLease(ctx context.Context, name, incarnation string) (bool, error) {
	if s.db == nil {
		return true, nil
	}
	resp, err := s.db.AcquireLease(ctx, &dbpb.AcquireLeaseRequest{
		Name:         nameLeaseName(name),
		Holder:       incarnation,
		Ttl:          durationpb.New(nameLeaseTTLBudget),
		HeartbeatTtl: durationpb.New(nameLeaseLivenessWindow),
	})
	if err != nil {
		return false, err
	}
	return resp.GetAcquired(), nil
}

// releaseNameLease surrenders the name's lease (a clean deregistration,
// F-31 §4): the successor's next registration acquires it INSTANTLY (no
// liveness-window wait). A no-op when the lease is absent or held by
// somebody else (ReleaseLease is holder-checked server-side).
func (s *GRPCServer) releaseNameLease(ctx context.Context, name, incarnation string) {
	if s.db == nil || incarnation == "" {
		return
	}
	if _, err := s.db.ReleaseLease(ctx, &dbpb.ReleaseLeaseRequest{
		Name:   nameLeaseName(name),
		Holder: incarnation,
	}); err != nil {
		s.logger.Warn("api: release name lease", "agent", name, "err", err)
	}
}

// requireNameLease admits a WORK verb (poll / start / watch-open) only for
// the incarnation that holds the name's lease (F-31 §4, HA): a displaced
// agent must not draw work for a contested name. Legacy posture (no
// incarnation presented) is admitted — the pre-lease contracts keep working
// for single-pod deployments and tests.
func (s *GRPCServer) requireNameLease(ctx context.Context, name, incarnation string) error {
	if incarnation == "" {
		return nil
	}
	if s.db == nil {
		return status.Error(codes.Unavailable, "database service is not configured")
	}
	resp, err := s.db.AcquireLease(ctx, &dbpb.AcquireLeaseRequest{
		Name:         nameLeaseName(name),
		Holder:       incarnation,
		Ttl:          durationpb.New(nameLeaseTTLBudget),
		HeartbeatTtl: durationpb.New(nameLeaseLivenessWindow),
	})
	if err != nil {
		return err
	}
	if resp.GetAcquired() {
		return nil
	}
	return status.Errorf(codes.PermissionDenied,
		"agent %q does not hold its name lease (another incarnation is live); re-register to contest the name",
		name)
}

// installLive places (or TAKES OVER) the name's live entry, resetting its
// contact clock. Called by RegisterAgent (post-guard) and WatchJobs-open.
func (s *GRPCServer) installLive(name, group string, environments []string, labels map[string]string, address string) {
	s.mu.Lock()
	s.live[name] = &liveAgent{
		name:         name,
		group:        group,
		environments: environments,
		labels:       labels,
		address:      address,
		lastSeen:     time.Now(),
	}
	s.mu.Unlock()
}

// DeregisterAgent removes the agent from the live registry and deletes its
// persistent record.
func (s *GRPCServer) DeregisterAgent(ctx context.Context, req *apipb.DeregisterAgentRequest) (*emptypb.Empty, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent name is required")
	}
	// F-30.3 S2: only the HOLDER OF THE NAME'S CREDENTIAL may deregister IT
	// (a stranger's credential cannot knock an agent offline).
	if err := s.requireAgentCredential(ctx, req.GetName()); err != nil {
		return nil, err
	}
	if _, err := s.db.DeleteAgent(ctx, &dbpb.DeleteAgentRequest{Name: req.GetName()}); err != nil {
		return nil, err
	}
	// F-31 §4 (HA): surrender the name's lease so a successor's registration
	// acquires it INSTANTLY (no liveness-window wait). Holder-checked
	// server-side: a deregistration that no longer holds the lease (it was
	// seized meanwhile) is a no-op — the rival keeps it.
	s.releaseNameLease(ctx, req.GetName(), req.GetIncarnation())
	s.removeLive(req.GetName())
	s.updateAgentMetrics()
	s.logger.Info("api: agent deregistered", "agent", req.GetName())
	s.recordAuditGRPC(audit.Event{
		Action:     audit.ActionAgentDeregister,
		TargetKind: audit.TargetAgent,
		TargetID:   req.GetName(),
		TargetName: req.GetName(),
		Outcome:    audit.OutcomeSuccess,
	}, req.GetName(), audit.ActorKindAgent, auditPeerAddr(ctx))
	s.publish(Event{Type: EventAgent, Agent: req.GetName(), Action: AgentDeregistered})
	s.publishAgentEvent(ctx, req.GetName(), "", AgentDeregistered)
	return &emptypb.Empty{}, nil
}

// Heartbeat refreshes the agent's last-seen timestamp.
func (s *GRPCServer) Heartbeat(ctx context.Context, req *apipb.HeartbeatRequest) (*apipb.HeartbeatResponse, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent name is required")
	}
	// F-30.3 S2/S3: the heartbeat revalidates the agent's identity CONTINUOUSLY
	// — a REVOKED (or expired) credential makes the beat fail, and a sustained
	// failure TEARS DOWN the agent's WatchJobs stream: the credential LAPSED
	// while the stream was open, and the agent cannot re-establish identity
	// without a valid credential. Transient blips (a single beat racing the
	// 30 s positive cache, a network dip) are forgiven by the grace window
	// (≈ cache TTL + one heartbeat, per the spec's revocation-latency bound).
	if err := s.requireAgentCredential(ctx, req.GetName()); err != nil {
		s.tearDownWatchOnCredentialLoss(req.GetName(), err)
		return nil, err
	}
	if _, err := s.db.HeartbeatAgent(ctx, &dbpb.HeartbeatAgentRequest{Name: req.GetName()}); err != nil {
		return nil, err
	}
	// A SOUND beat resets the credential-loss clock (F-30.3 S3).
	s.creditSound(req.GetName())
	// F-31 §4 (HA): the beat RENEWS the name's shared lease for the agent's
	// incarnation — the liveness that keeps rivals out. A renewal FAILURE
	// (another incarnation holds a live lease) reveals a SEIZED name: the
	// holder died and a rival reclaimed the stale lease (or a twin won the
	// race). The response flags it (lease_displaced — pod-affinity-proof, so
	// the agent learns even when the seizing pod ≠ this pod) and a sustained
	// revelation tears down the watch stream (the agent re-registers to
	// contest the name: it wins back a stale lease, or keeps retrying while a
	// live rival holds it). Transient DB trouble PROPAGATES as an error (a
	// blip must not be mistaken for a seizure).
	var displaced bool
	if inc := req.GetIncarnation(); inc != "" {
		holds, err := s.renewNameLease(ctx, req.GetName(), inc)
		if err != nil {
			return nil, err
		}
		if !holds {
			displaced = true
			s.noteSeizure(req.GetName())
		} else {
			s.clearSeizure(req.GetName())
		}
	}
	s.mu.Lock()
	if agent, ok := s.live[req.GetName()]; ok {
		agent.lastSeen = time.Now()
	}
	s.mu.Unlock()
	return &apipb.HeartbeatResponse{
		PollIntervalSeconds: int32(heartbeatInterval.Seconds()),
		LeaseDisplaced:      displaced,
	}, nil
}

// ---------------------------------------------------------------------------
// Execution side
// ---------------------------------------------------------------------------

// WatchJobs is a server stream: the agent identifies itself and receives a
// WatchMessage for every job dispatched to its group (a JobAssignment) and
// for every cancellation of a job it is running (a JobCancellation, F-05)
// until the stream closes.
func (s *GRPCServer) WatchJobs(req *apipb.WatchJobsRequest, stream grpc.ServerStreamingServer[apipb.WatchMessage]) error {
	if req.GetAgentName() == "" {
		return status.Error(codes.InvalidArgument, "agent_name is required")
	}
	// F-30.3 S2: VALIDATE AT OPEN — the stream is anchored to the credential
	// presented here; the heartbeat revalidates continuously (S3 tears the
	// stream down when the credential lapses).
	if err := s.requireAgentCredential(stream.Context(), req.GetAgentName()); err != nil {
		return err
	}
	// F-31 §4 (HA): a stream is CONTACT — the opener must hold the name's
	// lease (a displaced agent must not keep a push lane on a contested
	// name; its poll/start lanes are gated likewise). Legacy posture (no
	// incarnation) is admitted.
	if err := s.requireNameLease(stream.Context(), req.GetAgentName(), req.GetIncarnation()); err != nil {
		return err
	}
	name := req.GetAgentName()
	assignmentChannel := make(chan *apipb.WatchMessage, assignmentQueueSize)

	// TAKEOVER-SAFE INSTALL: the watcher entry and the live entry are swapped
	// UNDER ONE LOCK, and the replaced stream's channel is closed OUTSIDE it
	// (closing a channel runs no user code, but keeping the critical section
	// tight avoids handing the lock to a departing stream mid-install). The
	// generation counter stamps WHICH stream owns the name's registry entries:
	// a departing stream prunes ONLY its own generation, so a superseding
	// stream's install is never undone by the stream it replaced. (Without
	// this, the OLD stream's defer deleted the live entry the NEW stream had
	// JUST installed — the agent vanished from every push path (nudgeAgents /
	// dispatch walk s.live) while its healthy stream stayed registered, and
	// parked-job wake-ups went nowhere: the 2026-12-18 incident.)
	s.mu.Lock()
	s.streamGen[name]++
	gen := s.streamGen[name]
	if existing, ok := s.watchers[name]; ok {
		// An agent should have at most one stream; replace the stale one.
		close(existing)
	}
	s.watchers[name] = assignmentChannel
	s.mu.Unlock()
	// F-31 §4: installing the live entry (takeover-safe) resets the name's
	// contact clock — a reopened stream is activity.
	s.installLive(name, req.GetGroup(), req.GetEnvironments(), nil, "")

	defer func() {
		s.mu.Lock()
		if current := s.watchers[name]; current == assignmentChannel {
			delete(s.watchers, name)
		}
		// PRUNE THE LIVE ENTRY GENERATION-SAFELY: delete it only when this
		// stream still OWNS the name's registry (no newer stream took over).
		// A superseded stream must NOT erase its successor's live entry —
		// that erasure silenced every push path for the agent (see above).
		if s.streamGen[name] == gen {
			delete(s.live, name)
		}
		s.mu.Unlock()
	}()

	s.logger.Info("api: agent watching", "agent", name, "group", req.GetGroup())
	s.publish(Event{Type: EventAgent, Agent: name, Group: req.GetGroup(), Action: AgentWatching})
	s.publishAgentEvent(stream.Context(), name, req.GetGroup(), AgentWatching)
	s.updateAgentMetrics()
	for {
		select {
		case <-stream.Context().Done():
			s.logger.Info("api: agent stream closed", "agent", name)
			s.updateAgentMetrics()
			return nil
		case message, ok := <-assignmentChannel:
			if !ok {
				// Channel CLOSED (teardown on credential lapse, F-30.3 S3, or a
				// superseding stream): end the stream so the client's Recv
				// returns and the agent reopens (re-presenting its credential).
				s.logger.Info("api: agent watch channel closed; ending stream", "agent", name)
				s.updateAgentMetrics()
				return nil
			}
			if err := stream.Send(message); err != nil {
				s.logger.Warn("api: failed to send watch message", "agent", name, "err", err)
				s.updateAgentMetrics()
				return nil
			}
		}
	}
}

// GetJob claims a job's HYDRATED PAYLOAD for the caller's own execution
// (F-30.4): the caller must present a job token scoped to the job (obtained
// from the agent's StartJobExecution). The old mint-on-call behavior (coin a
// token for an unidentified caller, trusting the transport) is RETIRED.
//
// The token gate TOLERATES A TERMINAL JOB STATUS (allowTerminal): the token's
// owner is the job itself, so fetching one's own job after it finished is
// harmless — and REQUIRED: the worker's cancellation observer (F-05) polls
// GetJob to CONVERGE on a cancel, and a terminal-rejecting gate would leave
// it spinning on PermissionDenied until the F-03 watchdog. Signature /
// audience / job-binding are still enforced (garbage tokens are rejected).
func (s *GRPCServer) GetJob(ctx context.Context, req *apipb.GetJobRequest) (*apipb.Job, error) {
	if err := s.checkJobToken(ctx, req.GetId(), true); err != nil {
		return nil, err
	}
	job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetId()})
	if err != nil {
		return nil, err
	}
	apiJob := toAPIJob(job)
	s.hydrateJobPayload(ctx, apiJob, job)
	// ATTACH THE RESUME DIRECTIVE (F-13.1): when the job's execution is PARKED
	// at an approval gate and the gate has been APPROVED, the checkpoint
	// (gate step + recorded step results + banked elapsed time) rides the
	// payload so the resume worker replays from the gate with the prior
	// steps' outcomes interpolated. A REJECTED gate's parked execution is
	// finalized (failed) by the decision itself, so it never carries a
	// directive; an UNDECIDED parked execution carries none either (the
	// worker would have nothing to resume INTO).
	s.attachResumeDirective(ctx, apiJob, job)
	return apiJob, nil
}

// attachResumeDirective sets apiJob.ResumeDirective when the job's CURRENT
// attempt has an execution that PARKED at an approved gate (F-13.1): the
// checkpoint is the resume worker's replay fuel. Eligibility is keyed on the
// EXECUTION's checkpoint, NOT the job's transient status: the resume start
// flips the execution back to RUNNING BEFORE the resume worker claims its
// payload, so a status-keyed check would miss the directive exactly when it
// matters (and the worker would re-run the whole spec). The decision must be
// approved (a rejection/cancellation finalizes the execution — no directive);
// the execution must be live (PARKED between the decision and the wake, or
// RUNNING mid-resume). Best-effort: a listing failure leaves the directive
// unset (the worker then runs the spec from the top — degraded, but the job's
// decision state is authoritative elsewhere).
func (s *GRPCServer) attachResumeDirective(ctx context.Context, apiJob *apipb.Job, job *dbpb.Job) {
	if job.GetApprovalDecision() != "approved" {
		return
	}
	execs, err := s.db.ListJobExecutions(ctx, &dbpb.ListJobExecutionsRequest{JobId: job.GetId()})
	if err != nil {
		s.logger.Warn("api: resume directive: list executions", "job", job.GetId(), "err", err)
		return
	}
	for _, ex := range execs.GetExecutions() {
		switch ex.GetStatus() {
		case dbpb.JobStatus_JOB_STATUS_PARKED, dbpb.JobStatus_JOB_STATUS_RUNNING:
		default:
			continue // terminal (or never live): no replay owed
		}
		if cp := ex.GetParkCheckpoint(); cp != nil {
			apiJob.ResumeDirective = cp
			return
		}
	}
}

// hydrateJobPayload fills apiJob (built from the job-row dbpb.Job) with the
// execution-ready material the API computes: the dependent jobs'
// status/outputs (F-06), the pipeline's secrets as plaintext (F-12), the
// run's variables (F-21.1.3), and the environment approval gate (F-17).
// Shared by GetJob (the worker's payload claim, F-30.4) and DispatchJob's
// push preview. No token is attached HERE: tokens originate exclusively from
// the agent's StartJobExecution (F-30.4).
func (s *GRPCServer) hydrateJobPayload(ctx context.Context, apiJob *apipb.Job, job *dbpb.Job) {
	// Hand the target the status/outputs of the jobs this job depends on (F-06)
	// so a step's condition can reference them.
	apiJob.UpstreamJobs = s.upstreamJobsFor(ctx, apiJob)
	// Hand the target the pipeline's secrets as plaintext (F-12), decrypted
	// from the job's stored ciphertexts, so a step's spec can reference them.
	s.resolveSecrets(ctx, apiJob, job)
	// Resolve the job's variables (F-21.1.3) into the run's parameters, so a
	// step's spec can reference them as `{{ .params.name }}`.
	s.resolveVariables(ctx, apiJob, job)
	// Insert an F-13 approval step when the job's environment requires approval
	// (F-17), so the target pauses at the gate before it runs.
	s.applyEnvironmentApprovalGate(ctx, apiJob)
}

// StartJobExecution records that the calling agent has started running a job
// (fan-out): it creates the agent's JobExecution for the job's current
// attempt via the Database service and, on success, returns the freshly
// minted JOB TOKEN and the attempt number — NO PAYLOAD (F-30.4: the agent
// never hydrates the spec or secrets; the worker claims them from GetJob
// with the job token). A job that targets an agent group runs on every agent
// in the group, so the start is not exclusive:
// every agent in the group starts its own execution. Starting an execution
// for a job that is no longer pending (it reached a terminal state, or it is
// not targeted at an agent group) is rejected, so a job that finished before a
// slow agent started it is not run.
//
// Identity (F-30.3/F-30.4): the caller IDENTIFIES ITSELF WITH AN AGENT
// CREDENTIAL — agent_name must equal the credential holder's registered name
// (masquerading is rejected). StartJobExecution thus sits on the IDENTITY
// VERB side of the orthogonality cut: it bears the agent credential and
// RETURNS the job token (the worker's credential) — it is the transition
// verb, and the worker inherits nothing but the token it was handed.
func (s *GRPCServer) StartJobExecution(ctx context.Context, req *apipb.StartJobExecutionRequest) (*apipb.StartJobExecutionResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	// F-30.3/F-30.4: the start CLAIMS AN AGENT NAME — bind it to the
	// credential holder's registered identity (a credential cannot start
	// executions under another agent's name).
	if err := s.requireAgentCredential(ctx, req.GetAgentName()); err != nil {
		return nil, err
	}
	// F-31 §4 (HA): the start is admitted only for the incarnation that HOLDS
	// the name's lease (a displaced agent must not charge work to a contested
	// name). Legacy posture (no incarnation) is admitted.
	if err := s.requireNameLease(ctx, req.GetAgentName(), req.GetIncarnation()); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	resp, err := s.db.StartJobExecution(ctx, &dbpb.StartJobExecutionRequest{
		JobId:     req.GetJobId(),
		AgentName: req.GetAgentName(),
		Resume:    req.GetResume(),
	})
	if err != nil {
		return nil, err
	}
	if !resp.GetStarted() {
		// The job was not started (no longer pending, not targeted at an agent
		// group, the coordinate was already claimed, or — for a RESUME (F-13.1)
		// — the execution was not parked anymore); the caller skips it.
		return &apipb.StartJobExecutionResponse{Started: false}, nil
	}
	// SLIM HANDOFF (F-30.4): mint the job token for the NEW execution and
	// return it with the attempt number. The token is stamped with the
	// agent's name (attribution: the worker is anonymous to the API apart
	// from its job token, so its reports are credited to the agent's
	// execution via the token's agent_name claim). Nothing hydrated crosses
	// this call — the worker claims the payload via GetJob.
	att := resp.GetExecution().GetAttempt()
	job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetJobId()})
	if err != nil {
		return nil, err
	}
	// Announce the pending→running flip: the Database start transaction
	// flips the job row, but no status report follows until the worker
	// finishes (its ReportRunning only updates the execution, and the
	// scheduler's job-status loop only re-derives already-running jobs) —
	// without this the UIs would sit on "pending" until the job ended.
	// Fan out locally AND append to the shared event log (F-23), exactly
	// like ReportJobStatus does for its transitions.
	s.publish(Event{
		Type:        EventJobStatus,
		JobID:       req.GetJobId(),
		Status:      jobStatusName(job.GetStatus()),
		Attempt:     job.GetAttempt(),
		MaxAttempts: job.GetMaxAttempts(),
	})
	s.publishJobStatus(ctx, req.GetJobId(), job.GetStatus(), job.GetAttempt(), job.GetMaxAttempts())
	token := s.mintJobTokenForAgent(ctx, job, req.GetAgentName())
	if token == "" {
		// Minting failed (IdP outage): the execution EXISTS (recorded above)
		// but nobody can claim it — refuse loudly rather than strand a
		// running execution without a usable token (the F-03 watchdog would
		// eventually reap it; failing fast is kinder and diagnosable).
		return nil, status.Error(codes.Unavailable, "could not mint the job token for the new execution")
	}
	s.logger.Info("api: job execution started", "job", req.GetJobId(), "agent", req.GetAgentName(), "attempt", att)
	return &apipb.StartJobExecutionResponse{Started: true, JobToken: token, Attempt: att}, nil
}

// ListPendingJobs returns the pending jobs that target the caller's agent
// group (F-23). This is the agent's pull path: it polls it on a short
// interval to pick up jobs that were published while it was unreachable, so
// no job is stranded pending. It wraps the Database service's
// ListPendingByGroup.
func (s *GRPCServer) ListPendingJobs(ctx context.Context, req *apipb.ListPendingJobsRequest) (*apipb.ListPendingJobsResponse, error) {
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	// F-30.3 S2: the poll CLAIMS A GROUP — bind it to the credential holder's
	// REGISTERED group (a credential cannot poll another group's queue).
	agentName, err := s.bindAgentIdentity(ctx, req.GetGroup())
	if err != nil {
		return nil, err
	}
	// F-31 §4 (HA): the poll is admitted only for the incarnation that HOLDS
	// the AGENT NAME's lease (a displaced agent must not DRAW WORK for a
	// contested name). The lease is keyed on the AGENT NAME, never the group:
	// a group is shared by every agent in it, so a group-keyed lease would
	// let whichever incarnation grabbed it first block every sibling from
	// polling (the witnessed fan-out starvation). When the credential
	// verifier is disabled (legacy posture) the agent name is unknown, so the
	// check falls back to the group key — the pre-fix behavior, kept for the
	// credential-less deployments and tests that present no identity.
	leaseName := agentName
	if leaseName == "" {
		leaseName = req.GetGroup()
	}
	if err := s.requireNameLease(ctx, leaseName, req.GetIncarnation()); err != nil {
		return nil, err
	}
	resp, err := s.db.ListPendingByGroup(ctx, &dbpb.ListPendingByGroupRequest{
		Group:        req.GetGroup(),
		Environments: req.GetEnvironments(),
	})
	if err != nil {
		return nil, err
	}
	result := &apipb.ListPendingJobsResponse{}
	for _, job := range resp.GetJobs() {
		result.Jobs = append(result.Jobs, toAPIJob(job))
	}
	// WAKE-UP CATCH-UP (F-13.1): when the caller asks for wakeup jobs, ALSO
	// offer the PARKED jobs whose approval gate has been APPROVED and that
	// route to the caller (group or environment). The wake-up nudge is
	// best-effort (a dropped push must not strand a parked job forever — the
	// 2026-12-18 incident), so the poll doubles as the catch-up path: the
	// agent's StartJobExecution resume flavor revives the parked execution
	// idempotently (holding a parked execution for (job, agent, attempt) is
	// itself the authorization — only the agent that parked can revive it).
	if req.GetIncludeWakeupJobs() {
		wakeups, err := s.listWakeupJobs(ctx, req.GetGroup(), req.GetEnvironments())
		if err != nil {
			// Best-effort: a failed wakeup listing degrades to the pending-only
			// poll (the next poll retries; the nudge path may still deliver).
			s.logger.Warn("api: wakeup job listing failed", "err", err)
		} else {
			result.Jobs = append(result.Jobs, wakeups...)
		}
	}
	return result, nil
}

// listWakeupJobs returns the jobs whose approval gate has been APPROVED and
// that still owe a wake-up, routed to the caller's group or environments
// (F-13.1 wake-up catch-up). Routing mirrors ListPendingByGroup's OR-semantics:
// a job that targets the caller's group, or one of the caller's environments,
// is offered. The authoritative arbitration stays in StartJobExecution (the
// resume lane checks the caller HOLDS a parked execution for the coordinate).
//
// TWO poses qualify (F-13.1):
//   - a fully-PARKED job (no agent woke yet) whose gate is approved; AND
//   - a HALF-WOKEN fan-out job: the job ROW is RUNNING (the first agent to
//     wake flipped it) but SOME agent's execution is STILL parked (its start
//     was locked out / dropped before the fix, or the nudge raced the poll).
//     Such a job is invisible to a status=PARKED scan, so the catch-up ALSO
//     sweeps RUNNING jobs and keeps those that are approved AND still hold a
//     parked execution — giving the stranded sibling its wake-up back.
func (s *GRPCServer) listWakeupJobs(ctx context.Context, group string, environments []string) ([]*apipb.Job, error) {
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	routes := func(job *dbpb.Job) bool {
		return (group != "" && job.GetTargetGroup() == group) ||
			slices.Contains(environments, job.GetEnvironment())
	}
	var out []*apipb.Job
	seen := map[int64]struct{}{}
	// POSE 1 — fully parked: the ordinary wake-up candidates.
	parkedResp, err := s.db.ListJobs(ctx, &dbpb.ListJobsRequest{Status: dbpb.JobStatus_JOB_STATUS_PARKED})
	if err != nil {
		return nil, err
	}
	for _, job := range parkedResp.GetJobs() {
		if job.GetApprovalDecision() != "approved" || !routes(job) {
			continue
		}
		seen[job.GetId()] = struct{}{}
		out = append(out, toAPIJob(job))
	}
	// POSE 2 — half-woken fan-out: a RUNNING job whose gate is approved but
	// that still holds a parked execution (some sibling never woke). Sweep the
	// running jobs and keep those owing a wake-up. (The running population is
	// small; this only runs for callers that opted into wake-up catch-up.)
	runningResp, err := s.db.ListJobs(ctx, &dbpb.ListJobsRequest{Status: dbpb.JobStatus_JOB_STATUS_RUNNING})
	if err != nil {
		return nil, err
	}
	for _, job := range runningResp.GetJobs() {
		if job.GetApprovalDecision() != "approved" || !routes(job) {
			continue
		}
		if _, dup := seen[job.GetId()]; dup {
			continue
		}
		execs, err := s.db.ListJobExecutions(ctx, &dbpb.ListJobExecutionsRequest{JobId: job.GetId()})
		if err != nil {
			// Best-effort: a failed listing for one job does not abort the sweep.
			s.logger.Warn("api: wakeup sweep: list executions", "job", job.GetId(), "err", err)
			continue
		}
		stillParked := false
		for _, ex := range execs.GetExecutions() {
			if ex.GetStatus() == dbpb.JobStatus_JOB_STATUS_PARKED {
				stillParked = true
				break
			}
		}
		if !stillParked {
			continue // every execution woke (or none parked): nothing owed
		}
		seen[job.GetId()] = struct{}{}
		out = append(out, toAPIJob(job))
	}
	return out, nil
}

// ReportJobStatus updates a job's status (and timestamps) via the Database
// service. When job-token auth is enabled, the caller must present a valid job
// token scoped to this job.
func (s *GRPCServer) ReportJobStatus(ctx context.Context, req *apipb.ReportJobStatusRequest) (*apipb.Job, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetStatus() == dbpb.JobStatus_JOB_STATUS_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "status is required")
	}
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		return nil, err
	}
	// A report of awaiting_approval (F-13) is a job-level pause: the approval
	// gate is job-level (one approval unblocks every agent of a fan-out job),
	// so it is recorded on the job row — not an agent's execution — with the
	// message shown to the user. This applies to both group and single-target
	// jobs. The job row is updated directly (not via the execution), and the
	// status is published so the UI sees the gate and its message.
	if req.GetStatus() == dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL {
		if s.db == nil {
			return nil, status.Error(codes.Unavailable, "database service is not configured")
		}
		updated, err := s.db.UpdateJob(ctx, &dbpb.UpdateJobRequest{
			Id:                req.GetJobId(),
			Status:            req.GetStatus(),
			ApprovalMessage:   req.GetApprovalMessage(),
			ApprovalApprovers: req.GetApprovalApprovers(),
			ApprovalQuorum:    req.GetApprovalQuorum(),
			ApprovalStep:      req.GetApprovalStep(),
		})
		if err != nil {
			return nil, err
		}
		s.logger.Info("api: job awaiting approval", "job", req.GetJobId())
		s.recordAuditGRPC(audit.Event{
			Action:     audit.ActionJobStatus,
			TargetKind: audit.TargetJob,
			TargetID:   strconv.FormatInt(req.GetJobId(), 10),
			Outcome:    audit.OutcomeSuccess,
			Details:    auditJSON(map[string]any{"status": jobStatusName(updated.GetStatus()), "approval_message": req.GetApprovalMessage()}),
		}, s.reportActor(req.GetAgentName(), req.GetJobId()), audit.ActorKindAgent, auditPeerAddr(ctx))
		s.publish(Event{
			Type:        EventJobStatus,
			JobID:       req.GetJobId(),
			Status:      jobStatusName(updated.GetStatus()),
			Attempt:     updated.GetAttempt(),
			MaxAttempts: updated.GetMaxAttempts(),
		})
		s.publishJobStatus(ctx, req.GetJobId(), updated.GetStatus(), updated.GetAttempt(), updated.GetMaxAttempts())
		s.recordJobStatusMetrics(ctx, updated)
		return toAPIJob(updated), nil
	}
	// A report from a named agent for a job that targets an agent group is a
	// fan-out report: it is recorded against the agent's execution of the job
	// (one per agent), not the job row. The job's overall status is derived
	// from the executions by the scheduler's job-status loop, so the job row
	// and the job_status event are left for that loop.
	if req.GetAgentName() != "" && s.db != nil {
		job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetJobId()})
		if err != nil {
			return nil, err
		}
		if job.GetTargetGroup() != "" {
			if _, err := s.db.UpdateJobExecution(ctx, &dbpb.UpdateJobExecutionRequest{
				JobId:       req.GetJobId(),
				AgentName:   req.GetAgentName(),
				Status:      req.GetStatus(),
				FinishedAt:  req.GetFinishedAt(),
				StepResults: req.GetStepResults(),
				Outputs:     req.GetOutputs(),
			}); err != nil {
				return nil, err
			}
			s.logger.Info("api: job execution status reported", "job", req.GetJobId(), "agent", req.GetAgentName(), "status", req.GetStatus())
			s.recordAuditGRPC(audit.Event{
				Action:     audit.ActionJobStatus,
				TargetKind: audit.TargetJob,
				TargetID:   strconv.FormatInt(req.GetJobId(), 10),
				Outcome:    audit.OutcomeSuccess,
				Details:    auditJSON(map[string]any{"status": jobStatusName(req.GetStatus()), "agent": req.GetAgentName()}),
			}, s.reportActor(req.GetAgentName(), req.GetJobId()), audit.ActorKindAgent, auditPeerAddr(ctx))
			if s.metrics != nil {
				s.metrics.RecordJobStatus(jobStatusName(req.GetStatus()))
			}
			// SEAL THE AGENT'S LOG COORDINATES on a terminal execution report
			// (F-04 log history): the fan-out path never reaches the job-row
			// finalize below, so WITHOUT this eviction the API's per-(job,
			// log) uid cache would keep pointing at the OUTGOING attempt's
			// blobs — a re-run's output would APPEND ONTO the sealed records
			// (witness: a fan-out job's re-run stacked three copies of its
			// output inside the "#1" blob) instead of allocating the fresh
			// canonical names the archive freed. Evicting here makes the
			// incoming attempt's first append miss the cache, re-establish
			// the (freed) coordinate, and land on a fresh blob.
			if isTerminalJobStatusName(req.GetStatus()) {
				s.evictLogUIDs(req.GetJobId())
			}
			return toAPIJob(job), nil
		}
	}
	// A report from an ephemeral worker (no agent name) — or a job that does
	// not target an agent group — updates the job row directly.
	updated, err := s.db.UpdateJob(ctx, &dbpb.UpdateJobRequest{
		Id:          req.GetJobId(),
		Status:      req.GetStatus(),
		StartedAt:   req.GetStartedAt(),
		FinishedAt:  req.GetFinishedAt(),
		StepResults: req.GetStepResults(),
		Outputs:     req.GetOutputs(),
	})
	if err != nil {
		return nil, err
	}
	// Publish the job's actual (post-update) status, not the requested one: a
	// late report from a target on a job that already reached a terminal state
	// (e.g. cancelled, F-05) is a no-op, and the event should reflect the
	// status the job is actually in.
	s.logger.Info("api: job status reported", "job", req.GetJobId(), "status", updated.GetStatus())
	s.recordAuditGRPC(audit.Event{
		Action:     audit.ActionJobStatus,
		TargetKind: audit.TargetJob,
		TargetID:   strconv.FormatInt(req.GetJobId(), 10),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"status": jobStatusName(updated.GetStatus())}),
	}, s.reportActor(req.GetAgentName(), req.GetJobId()), audit.ActorKindAgent, auditPeerAddr(ctx))
	s.publish(Event{
		Type:        EventJobStatus,
		JobID:       req.GetJobId(),
		Status:      jobStatusName(updated.GetStatus()),
		Attempt:     updated.GetAttempt(),
		MaxAttempts: updated.GetMaxAttempts(),
	})
	// Append the status change to the shared event log so other API pods fan
	// it out to their UI clients (F-23).
	s.publishJobStatus(ctx, req.GetJobId(), updated.GetStatus(), updated.GetAttempt(), updated.GetMaxAttempts())
	s.recordJobStatusMetrics(ctx, updated)
	return toAPIJob(updated), nil
}

// ReportStepCompletion records that the calling agent completed a step of a
// job (the cross-agent step barrier). It forwards the report to the Database
// service, which upserts the agent's StepCompletion row for the job's current
// attempt. When job-token auth is enabled the caller must present a valid job
// token scoped to this job.
func (s *GRPCServer) ReportStepCompletion(ctx context.Context, req *apipb.ReportStepCompletionRequest) (*emptypb.Empty, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	if _, err := s.db.ReportStepCompletion(ctx, &dbpb.ReportStepCompletionRequest{
		JobId:     req.GetJobId(),
		AgentName: req.GetAgentName(),
		StepName:  req.GetStepName(),
	}); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// CheckStepBarrier reports whether the barrier for a job's step is satisfied
// (every agent alive at the step's start has completed it) or whether the job
// has been cancelled. It forwards the check to the Database service. An agent
// that is not alive is dropped from the barrier, so an agent that dies
// mid-step cannot wedge the job. When job-token auth is enabled the caller
// must present a valid job token scoped to this job.
func (s *GRPCServer) CheckStepBarrier(ctx context.Context, req *apipb.CheckStepBarrierRequest) (*apipb.CheckStepBarrierResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	resp, err := s.db.CheckStepBarrier(ctx, &dbpb.CheckStepBarrierRequest{
		JobId:    req.GetJobId(),
		StepName: req.GetStepName(),
	})
	if err != nil {
		return nil, err
	}
	return &apipb.CheckStepBarrierResponse{
		Satisfied: resp.GetSatisfied(),
		Cancelled: resp.GetCancelled(),
	}, nil
}

// CheckApproval reports the current state of a job's approval gate (F-13):
// whether it has been resolved (approved or rejected) or whether the job has
// been cancelled. An execution target paused at an approval step polls it until
// the gate is resolved. When job-token auth is enabled the caller must present
// a job token scoped to the job.
func (s *GRPCServer) CheckApproval(ctx context.Context, req *apipb.CheckApprovalRequest) (*apipb.CheckApprovalResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	// allowTerminal: a rejection moves the job to failed (terminal), which
	// would otherwise invalidate the agent's token and make this poll fail
	// before it can observe the rejection. The poll is read-only, so it is
	// safe to keep serving it for a finished job.
	if err := s.checkJobToken(ctx, req.GetJobId(), true); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetJobId()})
	if err != nil {
		return nil, err
	}
	return &apipb.CheckApprovalResponse{
		Resolved:  job.GetApprovalDecision() != "",
		Decision:  job.GetApprovalDecision(),
		Cancelled: job.GetStatus() == dbpb.JobStatus_JOB_STATUS_CANCELLED,
		Actor:     job.GetApprovalActor(),
		Reason:    job.GetApprovalReason(),
	}, nil
}

// StreamJobLogs is a client stream: an execution target (agent or agent)
// opens it at the start of a job and sends a JobLogChunk for each chunk of
// step output (stdout/stderr). The first chunk of each step's output carries
// metadata (job_id, step_name, stream); subsequent chunks carry data. The
// API persists the output to the artifacts service — one file per step
// (step-<n>.log) plus a combined job.log — and fans it out to the UI over the
// event hub as a job_log event. When job-token auth is enabled the caller
// must present a job token scoped to the job.
//
// Backpressure: the gRPC stream itself provides flow control between the
// target and the API (a slow API blocks the target's sends). A slow UI
// subscriber does not block the target: job_log events are dropped for
// subscribers whose buffer is full, and the UI resynchronizes from the
// persisted log (which is always complete) on reconnect.
//
// Resilience: a transient artifacts-service outage (a pod restart or scale
// event) does not tear down the target's stream. The API retries persisting
// each chunk (appendLogWithRetry) and, if the outage outlasts the retry
// budget, drops the chunk and continues — the stream stays alive and resumes
// persisting once the artifacts service recovers.
func (s *GRPCServer) StreamJobLogs(stream grpc.ClientStreamingServer[apipb.JobLogChunk, apipb.StreamJobLogsResponse]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	metadata := first.GetMetadata()
	if metadata == nil || metadata.GetJobId() == 0 {
		return status.Error(codes.InvalidArgument, "first chunk must carry metadata with job_id")
	}
	jobID := metadata.GetJobId()
	// Verify the caller's job token is scoped to this job, once, up front.
	if err := s.checkJobToken(stream.Context(), jobID, false); err != nil {
		return err
	}
	// Build the redactor for this job's secrets once (F-12): every chunk is
	// run through it before it is persisted or fanned out, so a secret's
	// plaintext never reaches the artifacts store or the UI.
	redactor := s.secretRedactorFor(stream.Context(), jobID)
	// Per-stream stamping state: the line-boundary tracker for the log this
	// stream writes (lazily created on the first chunk — the log's name is
	// only known then). A stream carries ONE step's output, so one stamper
	// suffices; the map keeps the shape reusable if that ever changes.
	stampers := map[string]*logLineStamper{}
	var received int64
	if err := s.handleLogChunk(stream.Context(), jobID, metadata, first.GetData(), first.GetEmittedAt().AsTime(), &received, redactor, stampers); err != nil {
		return err
	}
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if size := len(chunk.GetData()); size > maxLogChunkSize {
			return status.Errorf(codes.InvalidArgument, "log chunk of %d bytes exceeds limit of %d", size, maxLogChunkSize)
		}
		if err := s.handleLogChunk(stream.Context(), jobID, chunk.GetMetadata(), chunk.GetData(), chunk.GetEmittedAt().AsTime(), &received, redactor, stampers); err != nil {
			return err
		}
	}
	return stream.SendAndClose(&apipb.StreamJobLogsResponse{Received: received})
}

// handleLogChunk persists a chunk of job output to the artifacts service and
// publishes a job_log event. A chunk that carries metadata (the first chunk
// of a step's output) is attributed to that step; a chunk without metadata
// continues the current step.
//
// Before anything is persisted or fanned out, the chunk is run through the
// job's secret redactor (F-12), so a secret's plaintext is never written to
// the artifacts store or shown to the UI.
//
// Persistence is best-effort: if the artifacts service is unreachable the
// chunk is retried (appendLogWithRetry) and, if it still cannot be persisted
// within the retry budget, dropped — the stream is never torn down by an
// artifacts outage. The job_log event is always published so the UI sees the
// output in real time.
func (s *GRPCServer) handleLogChunk(ctx context.Context, jobID int64, metadata *apipb.JobLogMetadata, rawData []byte, emittedAt time.Time, received *int64, redactor *secretRedactor, stampers map[string]*logLineStamper) error {
	// Redact any secret plaintext from the output before it is persisted or
	// fanned out (F-12). A nil redactor (no secrets) leaves the data as-is.
	data := redactor.redact(rawData)
	if len(data) == 0 {
		return nil
	}
	stepName := "step-0"
	streamName := JobLogStreamStdout
	agentName := ""
	if metadata != nil {
		if name := metadata.GetStepName(); name != "" {
			stepName = name
		}
		streamName = jobLogStreamName(metadata.GetStream())
		agentName = metadata.GetAgentName()
	}
	jobIDStr := strconv.FormatInt(jobID, 10)
	// The log NAMES this chunk is persisted under (F-02 log separation): an
	// agent-stamped chunk goes to the agent's OWN records (combined
	// "<job>.log.<agent>", per-step "<step>.<agent>.log"); an unstamped chunk
	// falls back to the job-level names ("job.log", "<step>.log").
	combinedName, stepLogName := agentScopedLogNames(agentName, stepName)
	// TIMESTAMP STAMPING: every persisted line gains an RFC3339-millisecond
	// prefix ("2026-12-23T10:12:49.123Z ") carrying the moment the target
	// EMITTED the chunk (emittedAt; the API's receipt time when a legacy
	// target stamps none). Prefixing at WRITE time (not read time) keeps the
	// persisted bytes self-describing: the UI's timestamps toggle is a pure
	// client-side transform of the stored text, the cross-pod range-read tail
	// (F-23) ships the same stamped bytes, and archived attempts (#<gen>)
	// retain their stamps for free. The line-boundary state is threaded PER
	// LOG NAME (stampers) so a chunk that splits a line mid-way is stitched
	// correctly across chunks. The LIVE fan-out event below carries the RAW
	// (unstamped) data — the UI applies the same prefixing to its appended
	// chunks, so a toggled-on viewer never double-prefixes.
	st, ok := stampers[stepLogName]
	if !ok {
		st = &logLineStamper{atLineStart: true}
		stampers[stepLogName] = st
	}
	stamped := stampLogLines(st, data, emittedAt)
	// Persist to the artifacts service: one file per step plus the combined
	// job log. A nil artifacts client (e.g. in tests) skips persistence but
	// still fans the output out to the UI. A failure to persist (the artifacts
	// service is down and the retry budget is exhausted) drops the chunk
	// rather than failing the stream, so an artifacts outage never tears down
	// a target's log stream.
	//
	// DURABILITY DECOUPLEMENT (critical): persistence runs on a DETACHED
	// context (context.Background), NOT the stream's. A job that finishes in
	// milliseconds makes the agent CLOSE the stream almost immediately; the
	// stream's context then cancels, and any persistence still in flight
	// (establishing the log's record, appending the blob) abandons the
	// BUFFERED chunks — losing exactly the lines a consumer (the UI, an e2e
	// assertion) waits for. The persisted log must be complete even when the
	// producing stream is already gone.
	if s.artifacts != nil {
		durCtx := context.Background()
		// Persist the per-step log first. If it cannot be persisted (the
		// artifacts service is down and the retry budget is exhausted) the
		// chunk is dropped and the combined log is skipped too — both files
		// live in the same (unreachable) store, so retrying the second would
		// only double the time spent blocked on a down service.
		if _, err := s.appendLogWithRetry(durCtx, jobIDStr, stepLogName, stamped); err != nil {
			s.logger.Warn("api: dropping log chunk (artifacts unreachable)",
				"job", jobID, "step", stepName, "err", err)
		} else if size, err := s.appendLogWithRetry(durCtx, jobIDStr, combinedName, stamped); err != nil {
			s.logger.Warn("api: dropping job log chunk (artifacts unreachable)",
				"job", jobID, "log", combinedName, "err", err)
		} else {
			// The combined log grew to size bytes. Feed the coalescer (F-23):
			// at most one job_log_updated event per (job, log) per window is
			// published by the tail loop, carrying the latest size, so other
			// API pods can range-read the delta from the shared artifacts
			// store. The coalescer keys on the ACTUAL log name, so each
			// agent's combined log coalesces independently.
			s.coalescer.record(jobID, combinedName, stepName, streamName, agentName, size)
		}
	}
	*received += int64(len(data))
	if s.metrics != nil {
		s.metrics.AddLogStreamBytes(int64(len(data)))
	}
	// The LIVE event is a lightweight "this log grew" signal: it carries
	// only the file names (combined + per-step), not the chunk text. The UI
	// re-fetches the viewed file (throttled to one request per 500ms), so
	// the hub stays lean however chatty the output is and the pane always
	// shows the persisted, stamped bytes.
	s.publish(Event{
		Type:     EventJobLog,
		JobID:    jobID,
		StepName: stepName,
		Stream:   streamName,
		Agent:    agentName,
		Log:      combinedName,
		StepLog:  stepLogName,
	})
	return nil
}

// appendLogWithRetry appends data to the named log for the job via the
// artifacts service's AppendLog client stream, retrying on failure up to
// appendLogAttempts times (appendLogRetryDelay apart). It returns the log's
// total size after the append and the last error if the chunk could not be
// persisted within the budget, so the caller can drop it. The gRPC channel to
// the artifacts service reconnects on its own, so a brief outage (a pod
// restart or scale event) is ridden out by these retries: the chunk is
// persisted once the channel recovers.
func (s *GRPCServer) appendLogWithRetry(ctx context.Context, jobID, name string, data []byte) (int64, error) {
	var (
		err  error
		size int64
	)
	for attempt := 0; attempt < appendLogAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(appendLogRetryDelay):
			}
		}
		if size, err = s.appendLog(ctx, jobID, name, data); err == nil {
			return size, nil
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
	}
	return 0, err
}

// logUIDFor returns the uid of the blob holding the job's named log,
// ESTABLISHING it (allocate-kind=log) when the record does not exist yet.
// Established uids are cached per (jobID|name) so a log stream's BURSTS of
// chunks cause no per-chunk database round trips (F-21.6 storage redesign).
// Allocation adopts a sibling pod's provisional record for the same
// coordinate (stable uid), so racing creators converge on one blob.
func (s *GRPCServer) logUIDFor(ctx context.Context, jobID, name string) (string, error) {
	key := jobID + "|" + name
	s.logUidsMu.Lock()
	if uid, ok := s.logUids[key]; ok {
		s.logUidsMu.Unlock()
		return uid, nil
	}
	s.logUidsMu.Unlock()
	if s.resolver == nil {
		return "", status.Error(codes.Unavailable, "file resolver is not configured")
	}
	rec, err := s.resolver.ensureLog(ctx, jobID, name)
	if err != nil {
		return "", err
	}
	s.logUidsMu.Lock()
	s.logUids[key] = rec.GetUid()
	s.logUidsMu.Unlock()
	return rec.GetUid(), nil
}

// appendLog appends data to the named log for the job via the blob service's
// AppendBlob stream (addressed by the log's uid, F-21.6 storage redesign). It
// returns the log's total size (in bytes) after the append, which the caller
// uses to publish a job_log_updated pointer event (F-23): the publisher
// already knows the size from the AppendBlob response, so no extra stat call
// is needed. The record's size is reconciled BEST-EFFORT (syncLogSize swallows
// its own errors — the next append retries, and the size only feeds UI
// polling, never correctness).
func (s *GRPCServer) appendLog(ctx context.Context, jobID, name string, data []byte) (int64, error) {
	uid, err := s.logUIDFor(ctx, jobID, name)
	if err != nil {
		return 0, err
	}
	stream, err := s.artifacts.AppendBlob(ctx)
	if err != nil {
		return 0, err
	}
	if err := stream.Send(&artifactspb.BlobChunk{Id: uid, Data: data}); err != nil {
		return 0, err
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return 0, err
	}
	size := resp.GetSize()
	if s.resolver != nil {
		s.resolver.syncLogSize(ctx, uid, size)
	}
	return size, nil
}

// finalizeJobLogs seals a job's logs when the job reaches a TERMINAL state
// (F-21.6 storage redesign): each cached (job, log) uid's record size is
// reconciled with the blob's FINAL size (the last append's response is the
// authority, but a belt-and-braces stat here covers the corner where the
// final chunk was dropped by the retry budget) and the uid CACHE ENTRIES are
// EVICTED (a terminated job's logs are sealed; caching them forever would
// leak memory across a fleet's worth of finished jobs). Best-effort: a
// failure here never affects the status report that triggered it.
func (s *GRPCServer) finalizeJobLogs(ctx context.Context, jobID int64) {
	jobIDStr := strconv.FormatInt(jobID, 10)
	s.logUidsMu.Lock()
	keys := make([]string, 0)
	for key := range s.logUids {
		if strings.HasPrefix(key, jobIDStr+"|") {
			keys = append(keys, key)
		}
	}
	s.logUidsMu.Unlock()
	if len(keys) == 0 || s.resolver == nil {
		return
	}
	for _, key := range keys {
		uid := s.takeLogUID(key)
		if uid == "" {
			continue
		}
		ref := &artifactspb.BlobRef{Id: uid}
		if stat, err := s.artifacts.StatBlob(ctx, ref); err == nil {
			s.resolver.syncLogSize(ctx, uid, stat.GetSize())
		}
	}
}

// takeLogUID pops a cached uid (under the lock) for eviction.
func (s *GRPCServer) takeLogUID(key string) string {
	s.logUidsMu.Lock()
	defer s.logUidsMu.Unlock()
	uid := s.logUids[key]
	delete(s.logUids, key)
	return uid
}

// evictLogUIDs drops EVERY cached (job, log) uid for the job (under the
// lock), WITHOUT the size reconciliation finalizeJobLogs performs: the
// fan-out path's terminal-report hook needs only the eviction (the incoming
// attempt's first append must MISS the cache and re-establish the freed
// coordinate on a fresh blob). Best-effort and cheap.
func (s *GRPCServer) evictLogUIDs(jobID int64) {
	prefix := strconv.FormatInt(jobID, 10) + "|"
	s.logUidsMu.Lock()
	defer s.logUidsMu.Unlock()
	for key := range s.logUids {
		if strings.HasPrefix(key, prefix) {
			delete(s.logUids, key)
		}
	}
}

// isTerminalJobStatusName reports whether a reported job status is terminal
// (the episode's logs are complete and must be sealed): succeeded, failed,
// cancelled, timed_out, or skipped. Await-approval / proceed / parked are
// NON-terminal (the episode continues after the decision).
func isTerminalJobStatusName(status dbpb.JobStatus) bool {
	switch status {
	case dbpb.JobStatus_JOB_STATUS_SUCCEEDED, dbpb.JobStatus_JOB_STATUS_FAILED,
		dbpb.JobStatus_JOB_STATUS_CANCELLED, dbpb.JobStatus_JOB_STATUS_TIMED_OUT,
		dbpb.JobStatus_JOB_STATUS_SKIPPED:
		return true
	default:
		return false
	}
}

// jobLogStreamName maps a JobLogStream enum to the short name the UI uses.
func jobLogStreamName(stream apipb.JobLogStream) string {
	switch stream {
	case apipb.JobLogStream_JOB_LOG_STREAM_STDERR:
		return JobLogStreamStderr
	default:
		return JobLogStreamStdout
	}
}

// ExchangeJobToken lets a running job request a new job token with a
// different audience (e.g. for an outside resource the job needs to call).
// The caller presents its current job token (scoped to the job); the API
// mints a replacement scoped to the same job but the requested audience. This
// mirrors how a GitHub Actions runner requests a new token for a different
// audience mid-job. The exchanged token has a short lifetime (the request's
// expires_in, or the configured default — 15 minutes when unset — when unset)
// — unlike the job's own long-lived token, an exchanged token is a scoped
// credential for an outside resource. When job-token auth is disabled the RPC
// is a no-op that returns an empty token.
func (s *GRPCServer) ExchangeJobToken(ctx context.Context, req *apipb.ExchangeJobTokenRequest) (*apipb.ExchangeJobTokenResponse, error) {
	if !s.jobAuth.Enabled() {
		return &apipb.ExchangeJobTokenResponse{}, nil
	}
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAudience() == "" {
		return nil, status.Error(codes.InvalidArgument, "audience is required")
	}
	// The caller must present a valid job token scoped to this job.
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		return nil, err
	}
	// Look up the job so the new token carries the same pipeline/group scope
	// and the same trigger and upstream claims as the job's original token.
	// A nil db client (e.g. in tests) simply means the scope is left empty.
	var pipelineID int64
	var targetGroup, triggerName, triggerType string
	var upstreamClaims map[string]any
	if s.db != nil {
		job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetJobId()})
		if err != nil {
			return nil, err
		}
		pipelineID = job.GetPipelineId()
		targetGroup = job.GetTargetGroup()
		triggerName = job.GetTriggerName()
		triggerType = job.GetTriggerType()
		upstreamClaims = upstreamClaimsFromStruct(job.GetUpstreamClaims())
	}
	// The exchanged token's lifetime: the request's expires_in when set, else
	// the configured default (Exchange falls back to it when zero).
	var expiresIn time.Duration
	if d := req.GetExpiresIn(); d != nil {
		expiresIn = d.AsDuration()
	}
	token, err := s.jobAuth.Exchange(ctx, req.GetJobId(), pipelineID, targetGroup, triggerName, triggerType, req.GetAudience(), upstreamClaims, expiresIn)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "api: exchange job token: %v", err)
	}
	s.logger.Info("api: job token exchanged", "job", req.GetJobId(), "audience", req.GetAudience(), "expires_in", expiresIn)
	if s.metrics != nil {
		s.metrics.RecordTokenMinted("exchanged")
	}
	s.recordAuditGRPC(audit.Event{
		Action:     audit.ActionTokenExchange,
		TargetKind: audit.TargetJob,
		TargetID:   strconv.FormatInt(req.GetJobId(), 10),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"audience": req.GetAudience(), "expires_in": expiresIn.String()}),
	}, s.reportActor("", req.GetJobId()), audit.ActorKindAgent, auditPeerAddr(ctx))
	return &apipb.ExchangeJobTokenResponse{Token: token}, nil
}

// reportActor returns the actor identity for a job status report or token
// exchange from an execution target: the agent's name when the report names
// an agent (a long-lived agent), or the job's identity ("job:<id>") when it
// does not (an ephemeral worker reports against the job row directly).
func (s *GRPCServer) reportActor(agentName string, jobID int64) string {
	if agentName != "" {
		return agentName
	}
	return "job:" + strconv.FormatInt(jobID, 10)
}

// ---------------------------------------------------------------------------
// Notifications (F-18)
// ---------------------------------------------------------------------------

// SendEmail sends an SMTP message from the API's configured email server
// (F-18). The execution target renders the email step's fields against the
// step's condition context and hands the rendered values to the API; the API is
// the only component that opens an SMTP connection. When job-token auth is
// enabled the caller must present a job token scoped to the job.
//
// The body's content type selects how it is sent: "plain" (a text/plain
// message), "html" (a text/html message, sent as-is), or "markdown" (rendered
// to HTML by the API). A send that fails (an SMTP error) is reported as an
// error, which fails the step (and the job) unless the step sets
// ignore_failed (F-06).
func (s *GRPCServer) SendEmail(ctx context.Context, req *apipb.SendEmailRequest) (resp *apipb.SendEmailResponse, err error) {
	if s.metrics != nil {
		defer func() {
			if err == nil {
				s.metrics.RecordNotification("email", "sent")
			} else {
				s.metrics.RecordNotification("email", "failed")
			}
		}()
	}
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		return nil, err
	}
	if !s.email.Configured() {
		return nil, status.Error(codes.FailedPrecondition, "no email server is configured on the API")
	}
	if len(req.GetTo()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one recipient (to) is required")
	}
	// The sender: the step's from override, else the API's configured sender.
	from := req.GetFrom()
	if from == "" {
		from = s.email.From
	}
	if from == "" {
		return nil, status.Error(codes.FailedPrecondition, "no sender (from) is configured; set the API's email.from or the step's from")
	}
	// The content type selects how the body is sent (plain / html / markdown).
	contentType := strings.ToLower(req.GetContentType())
	if contentType == "" {
		contentType = "markdown"
	}
	var body, mimeSubtype string
	switch contentType {
	case "plain":
		body, mimeSubtype = req.GetBody(), "plain"
	case "html":
		body, mimeSubtype = req.GetBody(), "html"
	case "markdown":
		body, mimeSubtype = string(renderMarkdown(req.GetBody())), "html"
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported content_type %q (want plain, html, or markdown)", req.GetContentType())
	}
	// Build the MIME message. BCC recipients are in the message but not in the
	// SMTP envelope (so they are not revealed to the other recipients); the
	// envelope carries the To and Cc recipients.
	var msg bytes.Buffer
	fmt.Fprintf(&msg, "From: %s\r\n", from)
	fmt.Fprintf(&msg, "To: %s\r\n", strings.Join(req.GetTo(), ", "))
	if len(req.GetCc()) > 0 {
		fmt.Fprintf(&msg, "Cc: %s\r\n", strings.Join(req.GetCc(), ", "))
	}
	if len(req.GetBcc()) > 0 {
		fmt.Fprintf(&msg, "Bcc: %s\r\n", strings.Join(req.GetBcc(), ", "))
	}
	if req.GetReplyTo() != "" {
		fmt.Fprintf(&msg, "Reply-To: %s\r\n", req.GetReplyTo())
	}
	if req.GetSubject() != "" {
		fmt.Fprintf(&msg, "Subject: %s\r\n", req.GetSubject())
	}
	msg.WriteString("MIME-Version: 1.0\r\n")
	fmt.Fprintf(&msg, "Content-Type: text/%s; charset=UTF-8\r\n", mimeSubtype)
	msg.WriteString("\r\n")
	msg.WriteString(body)

	// The SMTP envelope recipients: To and Cc (BCC is hidden from the envelope).
	recipients := make([]string, 0, len(req.GetTo())+len(req.GetCc()))
	recipients = append(recipients, req.GetTo()...)
	recipients = append(recipients, req.GetCc()...)

	addr := net.JoinHostPort(s.email.Host, strconv.Itoa(s.email.EffectivePort()))
	conn, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "email: dial %s: %v", addr, err)
	}
	client, err := smtp.NewClient(conn, s.email.Host)
	if err != nil {
		_ = conn.Close()
		return nil, status.Errorf(codes.Internal, "email: %v", err)
	}
	defer client.Close()
	// Upgrade to TLS via STARTTLS when the API is configured to (the default).
	if s.email.EffectiveStartTLS() {
		if ok, _ := client.Extension("STARTTLS"); ok {
			if err := client.StartTLS(&tls.Config{ServerName: s.email.Host, InsecureSkipVerify: s.email.Insecure}); err != nil {
				return nil, status.Errorf(codes.Internal, "email: starttls: %v", err)
			}
		}
	}
	// Authenticate to the SMTP server when a username is configured.
	if s.email.Username != "" {
		if ok, _ := client.Extension("AUTH"); ok {
			if err := client.Auth(smtp.PlainAuth("", s.email.Username, s.email.Password, s.email.Host)); err != nil {
				return nil, status.Errorf(codes.Internal, "email: auth: %v", err)
			}
		}
	}
	if err := client.Mail(from); err != nil {
		return nil, status.Errorf(codes.Internal, "email: mail: %v", err)
	}
	for _, rcpt := range recipients {
		if err := client.Rcpt(rcpt); err != nil {
			return nil, status.Errorf(codes.Internal, "email: rcpt %s: %v", rcpt, err)
		}
	}
	wr, err := client.Data()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "email: data: %v", err)
	}
	if _, err := wr.Write(msg.Bytes()); err != nil {
		return nil, status.Errorf(codes.Internal, "email: write: %v", err)
	}
	if err := wr.Close(); err != nil {
		return nil, status.Errorf(codes.Internal, "email: close: %v", err)
	}
	if err := client.Quit(); err != nil {
		return nil, status.Errorf(codes.Internal, "email: quit: %v", err)
	}
	s.logger.Info("api: sent email", "job", req.GetJobId(), "to", req.GetTo(), "content_type", contentType)
	return &apipb.SendEmailResponse{}, nil
}

// SendWebhook performs an HTTP request from the API to the step's URL (F-18).
// The execution target renders the step's fields against the step's condition
// context and hands the rendered values to the API; the API is the only
// component that opens the outbound HTTP connection. When job-token auth is
// enabled the caller must present a job token scoped to the job.
//
// The body's content type selects how it is sent: "plain" (sent as-is, e.g.
// JSON/YAML — the step's own headers, e.g. Content-Type, apply), "html" (sent
// as-is), or "markdown" (rendered to HTML by the API). The response timeout is
// the step's requested timeout clamped to the API's configured maximum, or the
// API's configured default when the step sets none. A request that fails (a
// connection error, a non-2xx response, or a timeout) is reported as an error,
// which fails the step (and the job) unless the step sets ignore_failed (F-06).
func (s *GRPCServer) SendWebhook(ctx context.Context, req *apipb.SendWebhookRequest) (resp *apipb.SendWebhookResponse, err error) {
	if s.metrics != nil {
		defer func() {
			if err == nil {
				s.metrics.RecordNotification("webhook", "sent")
			} else {
				s.metrics.RecordNotification("webhook", "failed")
			}
		}()
	}
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		return nil, err
	}
	if req.GetUrl() == "" {
		return nil, status.Error(codes.InvalidArgument, "url is required")
	}
	// The response timeout: the step's requested timeout (clamped to the
	// configured maximum), or the configured default when the step sets none.
	timeout := s.webhook.EffectiveTimeout()
	if d := req.GetTimeout(); d != nil {
		if t := d.AsDuration(); t > 0 {
			if max := s.webhook.EffectiveTimeoutMax(); t > max {
				t = max
			}
			timeout = t
		}
	}
	// The content type selects how the body is sent (plain / html / markdown).
	contentType := strings.ToLower(req.GetContentType())
	if contentType == "" {
		contentType = "plain"
	}
	body := req.GetBody()
	var bodyCT string
	switch contentType {
	case "plain":
		// Sent as-is; the step's own headers (e.g. Content-Type) apply.
	case "html":
		bodyCT = "text/html; charset=UTF-8"
	case "markdown":
		body = string(renderMarkdown(req.GetBody()))
		bodyCT = "text/html; charset=UTF-8"
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported content_type %q (want plain, html, or markdown)", req.GetContentType())
	}
	method := req.GetMethod()
	if method == "" {
		method = http.MethodPost
	}
	// Bound the request by the clamped timeout (on top of the step's own
	// context, which is already bounded by the step's timeout when set).
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(reqCtx, method, req.GetUrl(), strings.NewReader(body))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "webhook: %v", err)
	}
	// The step's headers (each a "Name: Value" entry). A step-supplied
	// Content-Type takes precedence over the one derived from the content type.
	for _, h := range req.GetHeaders() {
		name, value, ok := strings.Cut(h, ":")
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "webhook: header %q is not a \"Name: Value\" entry", h)
		}
		name = strings.TrimSpace(name)
		if name == "" {
			return nil, status.Errorf(codes.InvalidArgument, "webhook: header %q has an empty name", h)
		}
		httpReq.Header.Set(name, strings.TrimSpace(value))
	}
	if bodyCT != "" && httpReq.Header.Get("Content-Type") == "" {
		httpReq.Header.Set("Content-Type", bodyCT)
	}
	client := s.webhookClient
	if client == nil {
		client = http.DefaultClient
	}
	httpResp, err := client.Do(httpReq)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "webhook: %v", err)
	}
	defer httpResp.Body.Close()
	_, _ = io.Copy(io.Discard, httpResp.Body)
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		return nil, status.Errorf(codes.Internal, "webhook: %s %s returned %d", method, req.GetUrl(), httpResp.StatusCode)
	}
	s.logger.Info("api: sent webhook", "job", req.GetJobId(), "url", req.GetUrl(), "status", httpResp.StatusCode)
	return &apipb.SendWebhookResponse{StatusCode: int32(httpResp.StatusCode)}, nil
}

// ClaimStepOnce (F-01) atomically claims the "run this step" slot for a step
// of a job. The execution target calls it before running a step with the
// `once` field set: when it returns true this target won the claim (it should
// run the step) and when it returns false another target already claimed it in
// the same attempt (this target should skip the step). The claim is durable in
// the Database service (keyed by job id + step name + attempt), so a retry
// (a new attempt) may run the step again. When job-token auth is enabled the
// caller must present a job token scoped to the job.
func (s *GRPCServer) ClaimStepOnce(ctx context.Context, req *apipb.ClaimStepOnceRequest) (*apipb.ClaimStepOnceResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	resp, err := s.db.ClaimStepOnce(ctx, &dbpb.ClaimStepOnceRequest{
		JobId:    req.GetJobId(),
		StepName: req.GetStepName(),
		Attempt:  req.GetAttempt(),
	})
	if err != nil {
		return nil, err
	}
	return &apipb.ClaimStepOnceResponse{Claimed: resp.GetClaimed()}, nil
}

// ---------------------------------------------------------------------------
// Restoration (F-22)
// ---------------------------------------------------------------------------

// InitiateRestore is the ARMED door into restoration (F-22): a rollback step
// handler on an execution target calls it (presenting the job's own token) to
// spawn a resumption of the job's OWN pipeline. The mediation applies the
// server-side guards, in order:
//
//  1. job-token validation (checkJobToken) — establishes the caller's job →
//     run → pipeline. CONTAINMENT PROPERTY: the anchor is always derived from
//     the caller's own pipeline; the request carries no pipeline id.
//  2. no re-arm (depth ≤ 1) — a caller whose run is rollback-origin
//     (trigger "rollback") is REFUSED: the resumption re-executes the anchor's
//     suffix, which includes the armed rollback job; allowing it would descend
//     generations. (The MANUAL door — POST /api/pipelines/{id}/restart — is
//     exempt: an operator may legitimately cascade, and every initiation is
//     audited.)
//  3. cooldown — the most recent rollback-origin run of the pipeline must be
//     OLDER than the configured cooldown (flap suppression).
//  4. anchor existence — the latest SUCCESSFUL, non-rollback-origin run of
//     the caller's pipeline (Database.PreviousSuccessfulRun); NotFound when
//     absent (nothing to restore to).
//  5. cut-point validity — delegated to the scheduler (Database.RestartRun
//     rejects a from_job absent from the anchor's jobs).
//
// It then asks the scheduler to RestartRun(anchor, from_job) and audits the
// initiation (actor "job:<id>", door "armed").
func (s *GRPCServer) InitiateRestore(ctx context.Context, req *apipb.InitiateRestoreRequest) (*apipb.InitiateRestoreResponse, error) {
	record := func(result string) {
		if s.metrics != nil {
			s.metrics.RecordRestoration("armed", result)
		}
	}
	if req.GetJobId() == 0 {
		record("error")
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetFromJob() == "" {
		record("error")
		return nil, status.Error(codes.InvalidArgument, "from_job is required")
	}
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		record("error")
		return nil, err
	}
	if s.db == nil {
		record("error")
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	if s.scheduler == nil {
		record("error")
		return nil, status.Error(codes.FailedPrecondition, "scheduler is not configured; restoration is unavailable")
	}
	// Establish the caller's job → run → pipeline (containment).
	callerJob, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetJobId()})
	if err != nil {
		record("error")
		return nil, err
	}
	if callerJob.GetRunId() == 0 || callerJob.GetPipelineId() == 0 {
		record("error")
		return nil, status.Error(codes.FailedPrecondition, "the calling job is not part of a pipeline run; restoration is unavailable")
	}
	callerRun, err := s.db.GetRun(ctx, &dbpb.GetRunRequest{Id: callerJob.GetRunId()})
	if err != nil {
		record("error")
		return nil, err
	}
	// Guard 2: no re-arm. A rollback-origin caller is refused (depth ≤ 1).
	if callerRun.GetTrigger() == "rollback" {
		record("rearmed")
		return nil, status.Error(codes.FailedPrecondition, "rollbacks do not re-arm: the calling run is itself a rollback (depth ≤ 1)")
	}
	pipelineID := callerJob.GetPipelineId()
	// Guard 3: cooldown (flap suppression). Compare the newest rollback-origin
	// run's START against now − cooldown.
	cooldown := s.rollbackCfg.EffectiveCooldown()
	if latest, cerr := s.db.LatestRollbackRun(ctx, &dbpb.LatestRollbackRunRequest{PipelineId: pipelineID}); cerr == nil {
		if started := latest.GetStartedAt(); started != nil && time.Since(started.AsTime()) < cooldown {
			record("cooldown")
			return nil, status.Errorf(codes.FailedPrecondition,
				"restoration cooldown: the most recent rollback of this pipeline started %s ago (minimum spacing %s)",
				time.Since(started.AsTime()).Round(time.Second), cooldown)
		}
	} else if status.Convert(cerr).Code() != codes.NotFound {
		// A TRANSIENT database error must not OPEN the floodgates: fail closed.
		record("error")
		return nil, status.Errorf(codes.Unavailable, "could not verify the restoration cooldown: %v", cerr)
	}
	// Guard 4: the anchor — the latest successful, NON-ROLLBACK-ORIGIN run of
	// the caller's own pipeline.
	anchor, err := s.db.PreviousSuccessfulRun(ctx, &dbpb.PreviousSuccessfulRunRequest{PipelineId: pipelineID})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			record("no_anchor")
		} else {
			record("error")
		}
		return nil, err
	}
	// Guard 5 + spawn: the scheduler restarts the anchor from the cut point
	// (a cut point absent from the anchor's jobs is rejected there).
	spawned, err := s.scheduler.RestartRun(ctx, &schedpb.RestartRunRequest{
		AnchorRunId: anchor.GetId(),
		FromJobKey:  req.GetFromJob(),
	})
	if err != nil {
		result := "error"
		if status.Code(err) == codes.NotFound {
			result = "invalid_cut_point"
		}
		record(result)
		return nil, err
	}
	record("initiated")
	s.logger.Info("api: resumption initiated (armed)", "caller_job", req.GetJobId(), "pipeline", pipelineID, "anchor", anchor.GetId(), "from_job", req.GetFromJob(), "new_run", spawned.GetId())
	s.recordAuditGRPC(audit.Event{
		Action:     audit.ActionRunRestore,
		TargetKind: audit.TargetRun,
		TargetID:   strconv.FormatInt(spawned.GetId(), 10),
		PipelineID: pipelineID,
		RunID:      spawned.GetId(),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"door": "armed", "anchor_run": anchor.GetId(), "from_job": req.GetFromJob()}),
	}, s.reportActor("", req.GetJobId()), audit.ActorKindSystem, auditPeerAddr(ctx))
	return &apipb.InitiateRestoreResponse{
		RunId:       spawned.GetId(),
		AnchorRunId: anchor.GetId(),
	}, nil
}

// GetRun is a LIGHTWEIGHT read of a run's current status (F-22): the rollback
// step handler polls it (while waiting on the resumption it initiated) to
// learn the resumption's verdict. It wraps the Database service's GetRun.
// When job-token auth is enabled the caller must present a job token scoped
// to the job.
func (s *GRPCServer) GetRun(ctx context.Context, req *apipb.GetRunRequest) (*dbpb.PipelineRun, error) {
	if req.GetRunId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "run_id is required")
	}
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	return s.db.GetRun(ctx, &dbpb.GetRunRequest{Id: req.GetRunId()})
}

// ReportChildDeath (F-30.4 slice 3): the supervising agent reports that its
// worker child for a job DIED ABNORMALLY and will not report the job's
// terminal status. Oracle validation: the presenter must (a) hold the agent
// credential bound to the claimed name (requireAgentCredential) and (b) be a
// REGISTERED member of the job's target group (servicing the job is inherent
// to belonging to its group — the same trust the dispatch path places in
// group membership). Then the DATABASE SERVICE marks the execution failed
// (scoped to (job, presenter, current attempt) — the presenter can only
// ever affect ITS OWN execution; F-05 immunity is honored there: an
// execution already terminal is left as-is). Fast failure: a single-target
// job flips its row now; a fan-out job's row is derived by the scheduler's
// job-status loop.
func (s *GRPCServer) ReportChildDeath(ctx context.Context, req *apipb.ReportChildDeathRequest) (*apipb.ReportChildDeathResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	if err := s.requireAgentCredential(ctx, req.GetAgentName()); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetJobId()})
	if err != nil {
		return nil, err
	}
	if job.GetTargetGroup() != "" {
		agentRow, err := s.db.GetAgent(ctx, &dbpb.GetAgentRequest{Name: req.GetAgentName()})
		if err != nil {
			return nil, status.Error(codes.PermissionDenied, "agent is not registered")
		}
		if agentRow.GetGroup() != job.GetTargetGroup() {
			return nil, status.Error(codes.PermissionDenied, "agent does not service the job's target group")
		}
	}
	resp, err := s.db.FailOrphanExecution(ctx, &dbpb.FailOrphanExecutionRequest{
		JobId:     req.GetJobId(),
		AgentName: req.GetAgentName(),
	})
	if err != nil {
		return nil, err
	}
	// Evict the uid cache when the execution flipped terminal: the next
	// attempt's first append must miss the cache and allocate a fresh blob
	// (the archive freed the canonical name). Without this, a child that
	// died mid-step (no terminal ReportJobStatus) left the cache pointing
	// at the outgoing episode's blob, and the re-run APPENDED onto it —
	// stacking two episodes in one "#N" record (witness: job 217).
	if resp.GetFailed() {
		s.evictLogUIDs(req.GetJobId())
	}
	s.logger.Info("api: child death reported", "job", req.GetJobId(), "agent", req.GetAgentName(), "failed", resp.GetFailed(), "reason", req.GetReason())
	s.recordAuditGRPC(audit.Event{
		Action:     audit.ActionJobStatus,
		TargetKind: audit.TargetJob,
		TargetID:   strconv.FormatInt(req.GetJobId(), 10),
		Outcome:    audit.OutcomeSuccess,
		Details:    auditJSON(map[string]any{"cause": "child_death", "failed": resp.GetFailed(), "reason": req.GetReason()}),
	}, req.GetAgentName(), audit.ActorKindAgent, auditPeerAddr(ctx))
	if resp.GetFailed() {
		s.publish(Event{Type: EventJobStatus, JobID: req.GetJobId(), Status: "failed"})
		s.publishJobStatus(ctx, req.GetJobId(), dbpb.JobStatus_JOB_STATUS_FAILED, job.GetAttempt(), job.GetMaxAttempts())
	}
	return &apipb.ReportChildDeathResponse{Failed: resp.GetFailed()}, nil
}

// ParkJobExecution checkpoints the calling worker's execution at an approval
// gate (F-13.1): the grace window elapsed without a decision and the worker
// is about to VOLUNTARILY DETACH. The API validates the job token, derives
// the owning agent from the token's agent_name claim (the worker holds no
// agent credential — attribution is baked into the token at mint), and
// forwards the checkpoint to the Database service's ParkExecution. A park
// that loses the race (a decision or a terminal report landed first) is a
// no-op server-side (F-05 immunity) — the worker exits with the reserved
// detach code either way; the orchestration owns the job from there.
func (s *GRPCServer) ParkJobExecution(ctx context.Context, req *apipb.ParkJobExecutionRequest) (*apipb.ParkJobExecutionResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetGateStep() == "" {
		return nil, status.Error(codes.InvalidArgument, "gate_step is required")
	}
	if err := s.checkJobToken(ctx, req.GetJobId(), false); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	// Derive the agent from the token's claim (unsigned decode suffices: the
	// signature was JUST verified by checkJobToken; this echoes the claim the
	// API itself stamped at mint).
	agentName := jobTokenAgentName(ctx)
	if agentName == "" {
		return nil, status.Error(codes.FailedPrecondition, "job token carries no agent_name claim; cannot attribute the park")
	}
	resp, err := s.db.ParkExecution(ctx, &dbpb.ParkExecutionRequest{
		JobId:       req.GetJobId(),
		AgentName:   agentName,
		GateStep:    req.GetGateStep(),
		StepResults: req.GetStepResults(),
	})
	if err != nil {
		return nil, err
	}
	if resp.GetParked() {
		s.logger.Info("api: job execution parked at approval gate", "job", req.GetJobId(), "agent", agentName, "gate_step", req.GetGateStep())
		s.publish(Event{Type: EventJobStatus, JobID: req.GetJobId(), Status: "parked"})
		job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetJobId()})
		if err == nil {
			s.publishJobStatus(ctx, req.GetJobId(), job.GetStatus(), job.GetAttempt(), job.GetMaxAttempts())
		}
	}
	return &apipb.ParkJobExecutionResponse{Parked: resp.GetParked()}, nil
}

// jobTokenAgentName extracts the agent_name claim from the incoming request's
// job token (the bearer the worker presents). Unsigned decode: the claim is
// attribution metadata the API itself stamped at mint, and the token's
// signature was verified upstream (checkJobToken) before this is called. ""
// when no bearer is present or the claim is absent.
func jobTokenAgentName(ctx context.Context) string {
	token := bearerToken(ctx)
	if token == "" {
		return ""
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return ""
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return ""
	}
	var claims struct {
		AgentName string `json:"agent_name"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return ""
	}
	return claims.AgentName
}

// VerifyJobToken (F-30.4 slice 3, item B3): the API's ATTESTATION of a job
// token's authenticity for the calling agent. The agent's supervision
// channel holds no JWKS and cannot verify RS256 signatures itself; on the
// RESUME admission lane (a worker reconnecting after the agent restarted)
// it asks HERE so the custody proof upgrades from an UNSIGNED decode to a
// SIGNATURE-VERIFIED one (routeable channel posture). The token is verified
// FULLY (signature, audience, job binding, non-terminal job) and the
// VERIFIED agent_name claim echoed — the name the API stamped when the
// agent started the execution. Identity verb: the caller presents its agent
// credential (whoever may ASK; the verdict is computed from the token
// alone).
func (s *GRPCServer) VerifyJobToken(ctx context.Context, req *apipb.VerifyJobTokenRequest) (*apipb.VerifyJobTokenResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetToken() == "" {
		return nil, status.Error(codes.InvalidArgument, "token is required")
	}
	if err := s.requireAgentCredential(ctx, ""); err != nil {
		return nil, err
	}
	if s.jobAuth == nil || !s.jobAuth.Enabled() {
		// Job-token auth disabled: there is no signature to verify — the
		// token is unchecked by everyone, so the attestation is AVAILABLE
		// but VACUOUS (enabled=false tells the caller to fall back to its
		// weaker unsigned decode; valid=false alone would be a spurious
		// DENIAL in the disabled posture).
		return &apipb.VerifyJobTokenResponse{Valid: false, Enabled: false}, nil
	}
	tokenJobID, err := s.jobAuth.Verify(ctx, req.GetToken())
	if err != nil || tokenJobID != req.GetJobId() {
		return &apipb.VerifyJobTokenResponse{Valid: false, Enabled: true}, nil
	}
	if s.db != nil {
		job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetJobId()})
		if err != nil || jobStatusIsTerminal(job.GetStatus()) {
			return &apipb.VerifyJobTokenResponse{Valid: false, Enabled: true}, nil
		}
	}
	claims, err := s.jobAuth.Claims(ctx, req.GetToken())
	if err != nil {
		return &apipb.VerifyJobTokenResponse{Valid: false, Enabled: true}, nil
	}
	name, _ := claims["agent_name"].(string)
	return &apipb.VerifyJobTokenResponse{Valid: true, AgentName: name, Enabled: true}, nil
}

// DiscoverAgentExecutions (F-30.4 slice 3, item B): the API's wrapper of the
// Database service's same-named verb for the CALLING AGENT: a fresh agent
// instance enumerates its OWN lineage's still-running executions (orphans of
// a predecessor incarnation) at boot, to adopt observation duty for each.
// Identity verb: the credential must be bound to the claimed name — an
// agent can only ever discover its own lineage.
func (s *GRPCServer) DiscoverAgentExecutions(ctx context.Context, req *dbpb.DiscoverAgentExecutionsRequest) (*dbpb.DiscoverAgentExecutionsResponse, error) {
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	if err := s.requireAgentCredential(ctx, req.GetAgentName()); err != nil {
		return nil, err
	}
	if s.db == nil {
		return nil, status.Error(codes.Unavailable, "database service is not configured")
	}
	return s.db.DiscoverAgentExecutions(ctx, req)
}

// renderMarkdown renders markdown to HTML using gomarkdown. It is used to
// render a notification body whose content type is "markdown" (F-18) before it
// is sent (an email's HTML body, or a webhook's HTML body).
func renderMarkdown(md string) []byte {
	return markdown.ToHTML([]byte(md), nil, nil)
}

// ---------------------------------------------------------------------------
// Dispatch (called by the scheduler)
// ---------------------------------------------------------------------------

// DispatchJob fans a job out to the live agents that serve it. A job that
// targets an environment (F-17) is dispatched to the live agents that belong
// to it; a job that targets a raw group (and no environment) is dispatched to
// the live agents in that group. A job with neither an environment nor a
// target group is for an ephemeral worker and is not dispatched to live
// agents.
func (s *GRPCServer) DispatchJob(ctx context.Context, req *apipb.DispatchJobRequest) (*apipb.DispatchJobResponse, error) {
	job := req.GetJob()
	if job == nil {
		return nil, status.Error(codes.InvalidArgument, "job is required")
	}
	group := job.GetTargetGroup()
	environment := job.GetEnvironment()
	if group == "" && environment == "" {
		return &apipb.DispatchJobResponse{Dispatched: 0}, nil
	}
	// The push is a SIGNAL (F-30.4): it carries the job id and nothing else —
	// the agent claims its own execution via StartJobExecution (which mints
	// the job token) and the worker claims the payload via GetJob. Neither
	// the spec nor the secrets cross the push.
	dispatched := s.dispatch(group, environment, job)
	if dispatched == 0 {
		s.logger.Warn("api: no live agents for job; job left pending",
			"job", job.GetId(), "group", group, "environment", environment)
	} else {
		s.logger.Info("api: job dispatched", "job", job.GetId(), "group", group, "environment", environment, "agents", dispatched)
	}
	// Append an assignment event to the shared event log (F-23) so other API
	// pods can nudge their local agents in the group (or, for an environment
	// job, that belong to the environment). This pod already pushed directly
	// to its local agents above; the event log is the cross-pod path.
	s.publishAssignment(ctx, job.GetId(), group, environment)
	return &apipb.DispatchJobResponse{Dispatched: int32(dispatched)}, nil
}

// publishAssignment appends an "assignment" event to the shared event log
// (F-23). It is best-effort: a failure to append does not fail the dispatch
// (the agent's periodic poll is the authoritative path).
func (s *GRPCServer) publishAssignment(ctx context.Context, jobID int64, group, environment string) {
	if s.db == nil {
		return
	}
	resp, err := s.db.PublishAssignment(ctx, &dbpb.PublishAssignmentRequest{JobId: jobID, TargetGroup: group, Environment: environment})
	if err != nil {
		s.logger.Warn("api: publish assignment event", "job", jobID, "err", err)
		return
	}
	s.markPublished(resp.GetId())
}

// NotifyJobStatus is called by the scheduler's watchdog to fan a job-status
// change (e.g. a job reaped as timed_out) out to the UI over the WebSocket
// event hub. It mirrors the job_status events the API publishes when a target
// reports a status via ReportJobStatus. It does not touch the database — the
// scheduler already persisted the change through the Database service — it
// only publishes the event.
func (s *GRPCServer) NotifyJobStatus(ctx context.Context, req *apipb.NotifyJobStatusRequest) (*emptypb.Empty, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetStatus() == dbpb.JobStatus_JOB_STATUS_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "status is required")
	}
	s.logger.Info("api: job status notified", "job", req.GetJobId(), "status", req.GetStatus())
	s.publish(Event{
		Type:        EventJobStatus,
		JobID:       req.GetJobId(),
		Status:      jobStatusName(req.GetStatus()),
		Attempt:     req.GetAttempt(),
		MaxAttempts: req.GetMaxAttempts(),
	})
	return &emptypb.Empty{}, nil
}

// NotifyRunStatus is called by the scheduler's run-status loop to fan a
// pipeline run status change out to the UI over the WebSocket event hub
// (F-07). It mirrors the run_status events the API publishes when a run is
// created. It does not touch the database — the scheduler already persisted
// the change through the Database service — it only publishes the event.
func (s *GRPCServer) NotifyRunStatus(ctx context.Context, req *apipb.NotifyRunStatusRequest) (*emptypb.Empty, error) {
	if req.GetRunId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "run_id is required")
	}
	if req.GetStatus() == dbpb.RunStatus_RUN_STATUS_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "status is required")
	}
	s.logger.Info("api: run status notified", "run", req.GetRunId(), "status", req.GetStatus())
	s.publish(Event{
		Type:   EventRunStatus,
		RunID:  req.GetRunId(),
		Status: runStatusName(req.GetStatus()),
	})
	return &emptypb.Empty{}, nil
}

// CancelJob is called by the scheduler to signal the execution target running
// a job to stop the work (F-05). For a long-lived agent it delivers a
// JobCancellation down the agent's WatchJobs stream; the agent interrupts
// the running step and reports the job as cancelled. For an ephemeral worker
// (no live agent stream) there is nothing to signal — the agent observes the
// cancellation on its next GetJob and stops on its own. It is a no-op when the
// job is not running on a live target.
func (s *GRPCServer) CancelJob(ctx context.Context, req *apipb.CancelJobRequest) (*emptypb.Empty, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	s.mu.Lock()
	var delivered int
	for name, channel := range s.watchers {
		select {
		case channel <- &apipb.WatchMessage{
			Message: &apipb.WatchMessage_Cancellation{Cancellation: &apipb.JobCancellation{JobId: req.GetJobId()}},
		}:
			delivered++
		default:
			s.logger.Warn("api: cancel queue full; agent will observe the status on its next report",
				"agent", name, "job", req.GetJobId())
		}
	}
	s.mu.Unlock()
	if delivered > 0 {
		s.logger.Info("api: job cancellation delivered", "job", req.GetJobId(), "agents", delivered)
	} else {
		s.logger.Info("api: no live agent to signal for job cancellation", "job", req.GetJobId())
	}
	// Append a cancel event to the shared event log (F-23) so other API pods
	// can deliver the cancellation to their local agents. This pod already
	// pushed directly to its local agents above.
	s.publishCancel(ctx, req.GetJobId())
	return &emptypb.Empty{}, nil
}

// publishCancel appends a "cancel" event to the shared event log (F-23).
// Best-effort: a failure does not fail the cancellation (the job is already
// marked cancelled in the database; the target's next report reconciles it).
func (s *GRPCServer) publishCancel(ctx context.Context, jobID int64) {
	if s.db == nil {
		return
	}
	resp, err := s.db.PublishCancel(ctx, &dbpb.PublishCancelRequest{JobId: jobID})
	if err != nil {
		s.logger.Warn("failed to publish cancel event", "job_id", jobID, "error", err)
		return
	}
	s.markPublished(resp.GetId())
}

// publishJobStatus appends a "job_status" event to the shared event log so
// every API pod can fan the status change out to its UI clients (F-23).
func (s *GRPCServer) publishJobStatus(ctx context.Context, jobID int64, status dbpb.JobStatus, attempt, maxAttempts int32) {
	if s.db == nil {
		return
	}
	resp, err := s.db.PublishJobStatus(ctx, &dbpb.PublishJobStatusRequest{
		JobId:       jobID,
		Status:      status,
		Attempt:     attempt,
		MaxAttempts: maxAttempts,
	})
	if err != nil {
		s.logger.Warn("failed to publish job_status event", "job_id", jobID, "error", err)
		return
	}
	s.markPublished(resp.GetId())
}

// publishRunStatus appends a "run_status" event to the shared event log so
// every API pod can fan the run status change out to its UI clients (F-23).
func (s *GRPCServer) publishRunStatus(ctx context.Context, runID int64, status dbpb.RunStatus) {
	if s.db == nil {
		return
	}
	resp, err := s.db.PublishRunStatus(ctx, &dbpb.PublishRunStatusRequest{RunId: runID, Status: status})
	if err != nil {
		s.logger.Warn("failed to publish run_status event", "run_id", runID, "error", err)
		return
	}
	s.markPublished(resp.GetId())
}

// publishAgentEvent appends a "agent" event to the shared event log so every
// API pod can fan the agent lifecycle change out to its UI clients (F-23).
func (s *GRPCServer) publishAgentEvent(ctx context.Context, name, group, action string) {
	if s.db == nil {
		return
	}
	resp, err := s.db.PublishAgentEvent(ctx, &dbpb.PublishAgentEventRequest{
		Name:   name,
		Group:  group,
		Action: action,
	})
	if err != nil {
		s.logger.Warn("failed to publish agent event", "agent", name, "error", err)
		return
	}
	s.markPublished(resp.GetId())
}

// publishLogUpdated appends a "job_log_updated" pointer event to the shared
// event log (F-23): it carries only the job id, log name, step name, stream,
// producing agent, and the current byte size — never the log bytes. Every API
// pod tails the log and, when it has UI clients watching the job, range-reads
// the new bytes from the shared artifacts store and fans them out.
func (s *GRPCServer) publishLogUpdated(ctx context.Context, jobID int64, log string, stepName string, stream string, agent string, size int64) {
	if s.db == nil {
		return
	}
	resp, err := s.db.PublishLogUpdated(ctx, &dbpb.PublishLogUpdatedRequest{
		JobId:    jobID,
		Log:      log,
		StepName: stepName,
		Stream:   stream,
		Agent:    agent,
		Size:     size,
	})
	if err != nil {
		s.logger.Warn("failed to publish job_log_updated event", "job_id", jobID, "error", err)
		return
	}
	s.markPublished(resp.GetId())
}

// dispatch pushes the assignment (job id only — F-30.4: the push is a
// signal, not a payload) to every live agent that serves the job and returns
// how many agents received it. A job that targets
// an environment (F-17) is pushed to the live agents that belong to it; a job
// that targets a raw group (and no environment) is pushed to the live agents
// in that group. The push is best-effort: an agent that receives it but does
// not actually serve the job (e.g. it is not in the environment's target
// group) is rejected when it starts the job (StartJobExecution is the
// authoritative routing gate).
func (s *GRPCServer) dispatch(group, environment string, job *apipb.Job) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var dispatchedCount int
	for name, agent := range s.live {
		if environment != "" {
			if !slices.Contains(agent.environments, environment) {
				continue
			}
		} else if agent.group != group {
			continue
		}
		assignmentChannel, ok := s.watchers[name]
		if !ok {
			continue
		}
		assignment := &apipb.WatchMessage{
			Message: &apipb.WatchMessage_Assignment{
				Assignment: &apipb.JobAssignment{Job: job, AgentName: name},
			},
		}
		select {
		case assignmentChannel <- assignment:
			dispatchedCount++
		default:
			s.logger.Warn("api: assignment queue full; job left for retry", "agent", name, "job", job.GetId())
		}
	}
	return dispatchedCount
}

// mintJobTokenForAgent requests a job token for job from the IdP when
// job-token auth is enabled, stamping the agent that started the execution
// (F-30.4: the worker spending the token is anonymous to the API apart from
// it, so its reports attribute to the agent's JobExecution via the token's
// agent_name claim). It returns "" when disabled or when minting fails (the
// caller decides how to treat a failed mint — StartJobExecution refuses
// loudly; a failed mint elsewhere degrades gracefully). The token carries the
// trigger that started the run (trigger_name/trigger_type) and the upstream
// OIDC claims a webhook caller presented (prefixed with upstream_), so a
// job's steps — and the outside resources they call — can see how the run was
// started.
func (s *GRPCServer) mintJobTokenForAgent(ctx context.Context, job *dbpb.Job, agentName string) string {
	if !s.jobAuth.Enabled() {
		return ""
	}
	token, err := s.jobAuth.Mint(ctx, job.GetId(), job.GetPipelineId(), job.GetTargetGroup(),
		job.GetTriggerName(), job.GetTriggerType(), agentName, upstreamClaimsFromStruct(job.GetUpstreamClaims()))
	if err != nil {
		s.logger.Warn("api: mint job token failed", "job", job.GetId(), "agent", agentName, "err", err)
		return ""
	}
	if s.metrics != nil {
		s.metrics.RecordTokenMinted("job")
	}
	return token
}

// ---------------------------------------------------------------------------
// Artifact proxy (forwarded to the artifacts service)
// ---------------------------------------------------------------------------

// toLogFile renders a storage_object record as the target-facing LogFile
// view (the logical file contract: namespace, name, size, born-at).
func toLogFile(rec *dbpb.StorageObject) *apipb.LogFile {
	return &apipb.LogFile{
		Namespace: rec.GetNamespace(),
		Name:      rec.GetName(),
		Size:      rec.GetSize(),
		CreatedAt: rec.GetCreatedAt(),
	}
}

// pumpUpload relays a target-facing LogFileChunk stream into a blob PutBlob
// CLIENT stream seeded with the record's uid, measuring the SHA-256 of the
// relayed bytes AS THEY FLOW (the API is the meter of record — writer
// attestations are never trusted). It returns the measured hash and the
// blob-reported stored size.
func pumpUpload(in grpc.ClientStreamingServer[apipb.LogFileChunk, apipb.LogFile], out grpc.ClientStreamingClient[artifactspb.BlobChunk, artifactspb.BlobStat], first *apipb.LogFileChunk, uid string) (string, int64, error) {
	h := sha256.New()
	send := func(f *apipb.LogFileChunk, withID bool) error {
		ch := &artifactspb.BlobChunk{Data: f.GetData()}
		if withID {
			ch.Id = uid
		}
		h.Write(f.GetData())
		return out.Send(ch)
	}
	if err := send(first, true); err != nil {
		return "", 0, err
	}
	for {
		chunk, err := in.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", 0, err
		}
		if err := send(chunk, false); err != nil {
			return "", 0, err
		}
	}
	stat, err := out.CloseAndRecv()
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), stat.GetSize(), nil
}

// UploadArtifact accepts a client-streaming artifact upload from an execution
// target and stores it THROUGH THE STORAGE-OBJECT LEDGER (F-21.6 storage
// redesign): the target's (namespace, name) contract is translated to a
// record (allocating one) and a blob (PutBlob by uid); the record is then
// confirmed with the blob-reported size and the API-measured SHA-256. A job
// may WRITE only into its own (job-id) namespace — the publish_artifact step
// relies on exactly this; run namespaces ("run:<id>") and the package
// registry are read-only for jobs (movement between namespaces is the
// API-side promotion operation).
func (s *GRPCServer) UploadArtifact(stream grpc.ClientStreamingServer[apipb.LogFileChunk, apipb.LogFile]) (err error) {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	meta := first.GetMetadata()
	if meta == nil || meta.GetNamespace() == "" || meta.GetName() == "" {
		return status.Error(codes.InvalidArgument, "first chunk must carry metadata with namespace and name")
	}
	ns, name := meta.GetNamespace(), meta.GetName()
	if strings.HasPrefix(ns, "run:") {
		return status.Error(codes.PermissionDenied, "a job cannot upload into a run's namespace")
	}
	if ns == "packages" {
		// The registry is human/CI territory (POST /api/packages); a job
		// deposits packages into its OWN namespace via publish_artifact.
		return status.Error(codes.PermissionDenied, "a job cannot upload into the package registry")
	}
	if err := s.checkArtifactToken(stream.Context(), ns); err != nil {
		return err
	}
	if s.resolver == nil {
		return status.Error(codes.Unavailable, "file resolver is not configured")
	}
	// Provision the record. Allocation ADOPTS a sibling's provisional record
	// for the same coordinate (stable uid across interruptions), so a
	// restarted uploader converges on the same blob.
	rec, err := s.resolver.allocate(stream.Context(), &dbpb.AllocateStorageObjectRequest{
		Kind:       "artifact",
		Namespace:  ns,
		Name:       name,
		UploadedBy: "job:" + ns, // a writable namespace is always the job's own id
	})
	if err != nil {
		return err
	}
	// Clear any PARTIAL blob a previous interrupted upload left at this uid
	// (the allocation adopts the sibling's record; the blob may linger
	// non-empty, and a put to a non-empty id fails) — a no-op when the blob
	// is absent.
	_, _ = s.artifacts.DeleteBlob(stream.Context(), &artifactspb.BlobRef{Id: rec.GetUid()})
	put, err := s.artifacts.PutBlob(stream.Context())
	if err != nil {
		return err
	}
	sum, size, err := pumpUpload(stream, put, first, rec.GetUid())
	if err != nil {
		// Interrupted upload: abandon the partial blob (the record stays
		// provisional and is reusable via adoption; pruning ages it out).
		_, _ = s.artifacts.DeleteBlob(stream.Context(), &artifactspb.BlobRef{Id: rec.GetUid()})
		return err
	}
	confirmed, err := s.resolver.confirm(stream.Context(), rec.GetUid(), size, sum)
	if err != nil {
		return err
	}
	if s.metrics != nil {
		s.metrics.AddArtifactBytes("upload", "artifact", size)
	}
	return stream.SendAndClose(toLogFile(confirmed))
}

// DownloadArtifact streams a file back to an execution target. The
// (namespace, name) contract is translated to the record's blob uid; the
// blob's HEAD FRAME (total size) is folded into the LogFile metadata so the
// target sees the TRUE size (exact for still-growing logs). A "run:<id>"
// pseudo-namespace is substituted with the run's actual store namespace
// after verifying the caller's job belongs to that run (F-21.6); a numeric
// namespace is the caller's own job-id namespace. Retrieval is recorded on
// the record (best-effort analytics).
func (s *GRPCServer) DownloadArtifact(req *apipb.LogFileRef, stream grpc.ServerStreamingServer[apipb.LogFileChunk]) error {
	effective, err := s.effectiveArtifactNamespace(stream.Context(), req.GetNamespace())
	if err != nil {
		return err
	}
	if s.resolver == nil {
		return status.Error(codes.Unavailable, "file resolver is not configured")
	}
	rec, err := s.resolver.getFile(stream.Context(), effective, req.GetName())
	if err != nil {
		return err
	}
	remote, err := s.artifacts.GetBlob(stream.Context(), &artifactspb.BlobRef{Id: rec.GetUid()})
	if err != nil {
		return err
	}
	head, err := remote.Recv()
	if err != nil {
		return err
	}
	view := toLogFile(rec)
	view.Size = head.GetSize() // the blob's truth (authoritative for logs)
	if err := stream.Send(&apipb.LogFileChunk{Metadata: view}); err != nil {
		return err
	}
	var downloaded int64
	for {
		chunk, err := remote.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&apipb.LogFileChunk{Data: chunk.GetData()}); err != nil {
			return err
		}
		downloaded += int64(len(chunk.GetData()))
	}
	if s.metrics != nil {
		s.metrics.AddArtifactBytes("download", "artifact", downloaded)
	}
	s.resolver.touch(stream.Context(), rec.GetUid())
	return nil
}

// GetArtifact returns a file's metadata (translated from its record).
func (s *GRPCServer) GetArtifact(ctx context.Context, req *apipb.LogFileRef) (*apipb.LogFile, error) {
	effective, err := s.effectiveArtifactNamespace(ctx, req.GetNamespace())
	if err != nil {
		return nil, err
	}
	if s.resolver == nil {
		return nil, status.Error(codes.Unavailable, "file resolver is not configured")
	}
	rec, err := s.resolver.getFile(ctx, effective, req.GetName())
	if err != nil {
		return nil, err
	}
	return toLogFile(rec), nil
}

// ListArtifacts lists a namespace's files (translated from its records). A
// non-empty namespace is scoped to that namespace's token; an empty
// namespace lists all artifacts and is not job-scoped.
func (s *GRPCServer) ListArtifacts(ctx context.Context, req *apipb.ListLogFilesRequest) (*apipb.ListLogFilesResponse, error) {
	namespace := req.GetNamespace()
	effective := namespace
	if namespace != "" {
		var err error
		effective, err = s.effectiveArtifactNamespace(ctx, namespace)
		if err != nil {
			return nil, err
		}
	}
	if s.resolver == nil {
		return nil, status.Error(codes.Unavailable, "file resolver is not configured")
	}
	objects, err := s.resolver.listFiles(ctx, effective, "artifact")
	if err != nil {
		return nil, err
	}
	out := &apipb.ListLogFilesResponse{}
	for _, o := range objects {
		out.Files = append(out.Files, toLogFile(o))
	}
	return out, nil
}

// DeleteArtifact removes a file (record THEN blob). A job may delete only
// from its own (job-id) namespace; run namespaces and the package registry
// are read-only for jobs (F-21.6).
func (s *GRPCServer) DeleteArtifact(ctx context.Context, req *apipb.LogFileRef) (*emptypb.Empty, error) {
	ns := req.GetNamespace()
	if strings.HasPrefix(ns, "run:") {
		return nil, status.Error(codes.PermissionDenied, "a job cannot delete from a run's namespace")
	}
	if ns == "packages" {
		return nil, status.Error(codes.PermissionDenied, "a job cannot delete from the package registry")
	}
	if err := s.checkArtifactToken(ctx, ns); err != nil {
		return nil, err
	}
	if s.resolver == nil {
		return nil, status.Error(codes.Unavailable, "file resolver is not configured")
	}
	if err := s.resolver.delete(ctx, ns, req.GetName()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// checkArtifactToken, when job-token auth is enabled, verifies the caller's
// job token is scoped to the job that owns the artifact. A job's artifacts
// and logs use the job's id as the namespace, so the namespace is parsed back
// to a job id and checked against the token. It is a no-op when job-token
// auth is disabled or the namespace is empty (not job-scoped).
//
// F-21.6 widens READ access to the run's store namespace: a namespace of the
// form "run:<id>" is substituted with the run's ACTUAL store namespace (the
// run's id — the database service fetches the run's packages there) and the
// caller's token is checked against the run's OWNING job (the job that
// presents the token must belong to that run). Writes (uploads) are never
// accepted into a run namespace — a job deposits packages into ITS OWN
// (job-id) namespace via the publish_artifact step, and movement between
// namespaces is the promotion operation (API-side, user-authenticated).
func (s *GRPCServer) checkArtifactToken(ctx context.Context, namespace string) error {
	if !s.jobAuth.Enabled() || namespace == "" {
		return nil
	}
	id, err := strconv.ParseInt(namespace, 10, 64)
	if err != nil {
		return status.Error(codes.InvalidArgument, "invalid artifact namespace")
	}
	return s.checkJobToken(ctx, id, false)
}

// effectiveArtifactNamespace resolves the namespace a proxied artifact call
// should ADDRESS, enforcing the caller's job-token scope (when job-token
// auth is enabled):
//
//   - an EMPTY namespace (list-all) passes through unchanged;
//   - the package REGISTRY namespace ("packages") is PUBLIC for reads: any
//     job with a valid (ACTIVE) token may download published packages. It is
//     not confusable with a job-id namespace (it is not numeric), so only the
//     token/activity check applies — no ownership check;
//   - a NUMERIC namespace is the caller's own job-id namespace (verified
//     against the token when auth is enabled);
//   - anything ELSE (including the retired "run:<id>" pseudo-namespace — run
//     namespaces no longer hold files since the storage redesign; a run's
//     packages are pinned by the per-run snapshot and read straight from the
//     registry) is rejected.
func (s *GRPCServer) effectiveArtifactNamespace(ctx context.Context, namespace string) (string, error) {
	if namespace == "" {
		return namespace, nil
	}
	// The package REGISTRY namespace (F-21.6) is PUBLIC for reads: any job
	// with a valid (active) token may download published packages.
	if namespace == "packages" {
		if s.jobAuth.Enabled() {
			token := bearerToken(ctx)
			if token == "" {
				return "", status.Error(codes.Unauthenticated, "job token is required")
			}
			jobID, verr := s.jobAuth.Verify(ctx, token)
			if verr != nil {
				return "", status.Error(codes.Unauthenticated, verr.Error())
			}
			if err := s.checkJobActive(ctx, jobID); err != nil {
				return "", err
			}
		}
		return namespace, nil
	}
	id, err := strconv.ParseInt(namespace, 10, 64)
	if err != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid artifact namespace %q (allowed: a job id, or \"packages\")", namespace)
	}
	if err := s.checkJobToken(ctx, id, false); err != nil {
		return "", err
	}
	return namespace, nil
}

// checkJobActive enforces checkJobToken's LIVE-STATUS gate for a job id whose
// token has ALREADY been verified (avoiding a double verify): the job must be
// pending or running. A nil db client skips the check (tests parity).
func (s *GRPCServer) checkJobActive(ctx context.Context, jobID int64) error {
	if s.db == nil {
		return nil
	}
	job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: jobID})
	if err != nil {
		return status.Error(codes.PermissionDenied, "caller's job is unknown")
	}
	if jobStatusIsTerminal(job.GetStatus()) {
		return status.Error(codes.PermissionDenied, "job is no longer running; its token is invalid")
	}
	return nil
}

// ---------------------------------------------------------------------------
// Internals
// ---------------------------------------------------------------------------

func (s *GRPCServer) removeLive(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.live, name)
	if assignmentChannel, ok := s.watchers[name]; ok {
		close(assignmentChannel)
		delete(s.watchers, name)
	}
}

// tearDownWatchOnCredentialLoss implements the SPEC's revocation bound:
// "the heartbeat fails and the watch stream tears down within one heartbeat
// + cache TTL." Calibration: a single failed beat only STARTS the clock (a
// blip — a network dip, a transient DB stall — is forgiven); the NEXT failed
// beat (one heartbeat later) exhausts the grace and CLOSES the agent's watch
// channel, so the stream ends and the agent cannot receive further
// assignments until it re-establishes identity with a valid credential. A
// successful beat RESETS the clock. Combined with the ≤30 s positive cache
// (revocation is invisible to beats WHILE the cache is warm), the worst-case
// teardown latency is cache TTL + one heartbeat — the spec's bound.
func (s *GRPCServer) tearDownWatchOnCredentialLoss(name string, cause error) {
	const grace = 1 * heartbeatInterval
	s.mu.Lock()
	agent, ok := s.live[name]
	if !ok {
		s.mu.Unlock()
		return
	}
	now := time.Now()
	if agent.lostCredSince.IsZero() {
		agent.lostCredSince = now // first failure: start the clock
		s.mu.Unlock()
		return
	}
	elapse := now.Sub(agent.lostCredSince)
	if elapse < grace {
		s.mu.Unlock()
		return
	}
	// Grace exhausted: tear the stream down.
	channel, hasStream := s.watchers[name]
	if hasStream {
		close(channel)
		delete(s.watchers, name)
	}
	delete(s.live, name)
	s.mu.Unlock()
	if hasStream {
		s.logger.Warn("api: agent credential lapsed; watch stream torn down",
			"agent", name, "elapsed", elapse.Round(time.Second), "cause", cause)
		s.updateAgentMetrics()
	}
}

// creditSound resets the credential-loss clock after a SUCCESSFUL beat.
func (s *GRPCServer) creditSound(name string) {
	s.mu.Lock()
	if agent, ok := s.live[name]; ok && !agent.lostCredSince.IsZero() {
		agent.lostCredSince = time.Time{}
	}
	s.mu.Unlock()
}

// noteSeizure arms (or extends) the name-seizure clock after a heartbeat
// revealed the agent's lease is held by ANOTHER incarnation (F-31 §4, HA).
// A single revelation only STARTS the clock (a blip — a renewal racing a
// rival's takeover, a transient DB oddity — is forgiven); the NEXT revelation
// (one heartbeat later) exhausts the grace and tears the watch stream down,
// mirroring the credential-loss bound (≤ one heartbeat + the reveal).
func (s *GRPCServer) noteSeizure(name string) {
	s.mu.Lock()
	agent, ok := s.live[name]
	if !ok {
		s.mu.Unlock()
		return
	}
	now := time.Now()
	if agent.seizedSince.IsZero() {
		agent.seizedSince = now
		s.mu.Unlock()
		return
	}
	elapse := now.Sub(agent.seizedSince)
	if elapse < heartbeatInterval {
		s.mu.Unlock()
		return
	}
	channel, hasStream := s.watchers[name]
	if hasStream {
		close(channel)
		delete(s.watchers, name)
	}
	delete(s.live, name)
	s.mu.Unlock()
	if hasStream {
		s.logger.Warn("api: agent name lease seized by another incarnation; watch stream torn down",
			"agent", name, "elapsed", elapse.Round(time.Second))
		s.updateAgentMetrics()
	}
}

// clearSeizure disarms the name-seizure clock after a SOUND renewal (the
// lease is the agent's again — a disputed window settled in its favor).
func (s *GRPCServer) clearSeizure(name string) {
	s.mu.Lock()
	if agent, ok := s.live[name]; ok && !agent.seizedSince.IsZero() {
		agent.seizedSince = time.Time{}
	}
	s.mu.Unlock()
}

// agentStates snapshots the live agents' identity and state for the agents
// gauge (F-20): an agent that holds an open WatchJobs stream is "watching",
// otherwise it is "registered".
func (s *GRPCServer) agentStates() []metrics.AgentState {
	s.mu.Lock()
	defer s.mu.Unlock()
	states := make([]metrics.AgentState, 0, len(s.live))
	for name, w := range s.live {
		state := "registered"
		if _, ok := s.watchers[name]; ok {
			state = "watching"
		}
		states = append(states, metrics.AgentState{
			Group:        w.group,
			Environments: w.environments,
			State:        state,
		})
	}
	return states
}

// updateAgentMetrics refreshes the agents gauge from the live registry. It
// is a no-op when metrics are disabled.
func (s *GRPCServer) updateAgentMetrics() {
	if s.metrics == nil {
		return
	}
	s.metrics.UpdateAgents(s.agentStates())
}

// recordJobStatusMetrics records a job status transition (F-20) and, when the
// job reached a terminal state with both a start and finish timestamp, its
// duration. It is a no-op when metrics are disabled.
func (s *GRPCServer) recordJobStatusMetrics(ctx context.Context, job *dbpb.Job) {
	if job == nil {
		return
	}
	// Seal the job's logs when it reaches a terminal state (F-21.6 storage
	// redesign): reconcile the records' sizes with the blobs' final sizes and
	// evict the per-(job,log) uid cache (a terminated job's logs are sealed;
	// caching them forever leaks memory across a fleet's worth of finished
	// jobs). Independent of metrics (finalization runs even when metrics are
	// disabled).
	if jobStatusIsTerminal(job.GetStatus()) {
		s.finalizeJobLogs(ctx, job.GetId())
	}
	if s.metrics == nil {
		return
	}
	status := jobStatusName(job.GetStatus())
	s.metrics.RecordJobStatus(status)
	if started := job.GetStartedAt(); started != nil {
		if finished := job.GetFinishedAt(); finished != nil {
			d := finished.AsTime().Sub(started.AsTime())
			if d >= 0 {
				s.metrics.ObserveJobDuration(status, d)
			}
		}
	}
}

// checkJobToken, when job-token auth is enabled, verifies that the caller
// presented a valid job token scoped to jobID and that the job is still
// active (pending or running). A job token's exp claim is a long placeholder
// (the token is meant to live as long as the job runs), so the API gates the
// token's validity on the job's live status in the database: once the job
// reaches a terminal state (succeeded, failed, cancelled, timed_out, or
// skipped) its token is invalid, so a token for a finished job cannot be
// reused. A job that is still pending or running is active, so its token is
// valid. A nil db client (e.g. in tests) cannot check the status, so the
// status check is skipped. It is a no-op when job-token auth is disabled.
//
// allowTerminal relaxes the status gate: a read-only poll that must keep
// working after the job reaches a terminal state (the approval gate's
// CheckApproval, which a target paused at a gate polls to observe a rejection
// that has already moved the job to failed) passes true so the token is
// accepted even for a finished job. Every other call site passes false.
func (s *GRPCServer) checkJobToken(ctx context.Context, jobID int64, allowTerminal bool) error {
	if !s.jobAuth.Enabled() {
		return nil
	}
	token := bearerToken(ctx)
	if token == "" {
		return status.Error(codes.Unauthenticated, "job token is required")
	}
	tokenJobID, err := s.jobAuth.Verify(ctx, token)
	if err != nil {
		return status.Error(codes.Unauthenticated, err.Error())
	}
	if tokenJobID != jobID {
		return status.Error(codes.PermissionDenied, "job token is not scoped to this job")
	}
	// The token's exp claim is a long placeholder, so the API gates the token's
	// validity on the job's live status: a token for a job that has reached a
	// terminal state is invalid (the job is no longer running). A nil db client
	// (e.g. in tests) cannot check the status, so the check is skipped.
	if s.db != nil {
		job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: jobID})
		if err != nil {
			return status.Error(codes.Unauthenticated, "job token could not be validated")
		}
		if !allowTerminal && jobStatusIsTerminal(job.GetStatus()) {
			return status.Error(codes.PermissionDenied, "job is no longer running; its token is invalid")
		}
	}
	return nil
}

// jobStatusIsTerminal reports whether a job's status is a terminal state (the
// job has finished and will not run again): a job in a terminal state has no
// active work, so its job token is invalid. A job that is pending or running
// is not terminal.
func jobStatusIsTerminal(status dbpb.JobStatus) bool {
	switch status {
	case dbpb.JobStatus_JOB_STATUS_SUCCEEDED,
		dbpb.JobStatus_JOB_STATUS_FAILED,
		dbpb.JobStatus_JOB_STATUS_CANCELLED,
		dbpb.JobStatus_JOB_STATUS_TIMED_OUT,
		dbpb.JobStatus_JOB_STATUS_SKIPPED:
		return true
	default:
		return false
	}
}

// bearerToken returns the bearer token from the request's authorization
// metadata, or "" when absent.
func bearerToken(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return ""
	}
	const prefix = "bearer "
	if len(vals[0]) < len(prefix) || !strings.EqualFold(vals[0][:len(prefix)], prefix) {
		return ""
	}
	return vals[0][len(prefix):]
}

func toAPIJob(job *dbpb.Job) *apipb.Job {
	return &apipb.Job{
		Id:             job.GetId(),
		PipelineId:     job.GetPipelineId(),
		Name:           job.GetName(),
		Status:         job.GetStatus(),
		TargetGroup:    job.GetTargetGroup(),
		StartedAt:      job.GetStartedAt(),
		FinishedAt:     job.GetFinishedAt(),
		Spec:           job.GetSpec(),
		Attempt:        job.GetAttempt(),
		MaxAttempts:    job.GetMaxAttempts(),
		DependsOn:      job.GetDependsOn(),
		StepResults:    job.GetStepResults(),
		Outputs:        job.GetOutputs(),
		IgnoreFailed:   job.GetIgnoreFailed(),
		FailureMode:    job.GetFailureMode(),
		StepBarrier:    job.GetStepBarrier(),
		Key:            job.GetKey(),
		TriggerName:    job.GetTriggerName(),
		TriggerType:    job.GetTriggerType(),
		UpstreamClaims: job.GetUpstreamClaims(),
		RunId:          job.GetRunId(),
		RunParams:      job.GetRunParams(),
		// The run's resolved package snapshot (F-21.6): reference name →
		// stored file name. Handed to the execution target so the
		// download_artifact step handler can resolve a spec.artifacts
		// reference to the version the run picked.
		Artifacts:           job.GetArtifacts(),
		ApprovalMessage:     job.GetApprovalMessage(),
		ApprovalDecision:    job.GetApprovalDecision(),
		ApprovalActor:       job.GetApprovalActor(),
		ApprovalReason:      job.GetApprovalReason(),
		ApprovalRequestedAt: job.GetApprovalRequestedAt(),
		ApprovalDecidedAt:   job.GetApprovalDecidedAt(),
		// The CURRENT gate's approver references and quorum depth (F-27), so
		// the UI can name the waiting party(ies) and show quorum progress.
		ApprovalApprovers: job.GetApprovalApprovers(),
		ApprovalQuorum:    job.GetApprovalQuorum(),
		Environment:       job.GetEnvironment(),
		Approval:          job.GetApproval(),
		// The job's dependency observations (F-22): the terminal outcomes the
		// scheduler's dependency resolver captured at release time. Handed to
		// the execution target (populated into upstream_jobs by
		// upstreamJobsFor) so a branch job's step conditions can route on
		// {{ .deps.<key>.status }} / {{ .deps.<key>.outputs.<name> }}.
		DependencyObservations: job.GetDependencyObservations(),
		Branch:                 job.GetBranch(),
		CarriedOver:            job.GetCarriedOver(),
	}
}

// applyEnvironmentApprovalGate inserts an F-13 approval step at the front of
// the job's spec when the job's environment requires approval (F-17). The
// environment's requires_approval flag is the default; the job's own approval
// override (none / required) takes precedence. A job that targets no
// environment (or an environment that is missing) is left unchanged. The
// inserted step pauses the job at the gate (awaiting_approval) until an
// authorized user approves or rejects it, exactly like a pipeline-authored
// approval step. It is a no-op when the job's spec is nil or the gate is not
// required.
func (s *GRPCServer) applyEnvironmentApprovalGate(ctx context.Context, apiJob *apipb.Job) {
	if apiJob.GetEnvironment() == "" {
		return
	}
	env, err := s.db.GetEnvironment(ctx, &dbpb.GetEnvironmentRequest{Name: apiJob.GetEnvironment()})
	if err != nil {
		// The environment is missing (it was deleted, or the Database client is
		// unavailable): the gate is not applied (the job runs without it).
		return
	}
	// The job's approval override takes precedence over the environment's
	// requires_approval flag: required inserts a gate even if the environment
	// does not require one; none skips the gate even if it does. When the job
	// sets no override (unspecified) the environment's flag decides.
	requires := env.GetRequiresApproval()
	switch apiJob.GetApproval() {
	case dbpb.ApprovalPolicy_APPROVAL_POLICY_NONE:
		requires = false
	case dbpb.ApprovalPolicy_APPROVAL_POLICY_REQUIRED:
		requires = true
	}
	if !requires {
		return
	}
	spec := apiJob.GetSpec()
	if spec == nil {
		spec = &dbpb.JobSpec{}
	}
	// The synthesized gate carries a FIXED step name (F-27): the approval
	// handler records it on the job (approval_step) so the quorum vote ledger
	// can attribute votes to this gate distinctly from a pipeline-authored
	// approval step.
	const environmentGateStep = "environment-approval"
	gate := &dbpb.JobStep{
		Name: environmentGateStep,
		Type: executor.TypeApproval,
		Params: map[string]*dbpb.ParamValue{
			"message": {String_: fmt.Sprintf("Approve deployment of job %q to environment %q", apiJob.GetName(), apiJob.GetEnvironment())},
		},
	}
	steps := append([]*dbpb.JobStep{gate}, spec.GetSteps()...)
	apiJob.Spec = &dbpb.JobSpec{
		Steps:           steps,
		Timeout:         spec.GetTimeout(),
		Retry:           spec.GetRetry(),
		IgnoreFailed:    spec.GetIgnoreFailed(),
		FailureMode:     spec.GetFailureMode(),
		StepBarrier:     spec.GetStepBarrier(),
		ConcurrencyKeys: spec.GetConcurrencyKeys(),
	}
}

// resolveSecrets decrypts the job's stored secret ciphertexts (F-12) into a
// name -> plaintext map and sets it on the API job handed to an execution
// target. The target interpolates the values into the job's spec (`{{
// .secrets.name }}`) before it runs. A job whose pipeline has no secrets (or a
// nil secret store) is left unchanged. A ciphertext that fails to decrypt (the
// key changed since it was written) is logged and dropped rather than failing
// the dispatch: the job's spec that references it will then fail to
// interpolate, which is a clearer signal than a half-dispatched job.
func (s *GRPCServer) resolveSecrets(ctx context.Context, apiJob *apipb.Job, dbJob *dbpb.Job) {
	if s.secretStore == nil || len(dbJob.GetSecrets()) == 0 {
		return
	}
	plaintext := make(map[string]string, len(dbJob.GetSecrets()))
	var decrypted int
	for _, secret := range dbJob.GetSecrets() {
		value, err := s.secretStore.Decrypt(ctx, secret.GetEncrypted())
		if err != nil {
			s.logger.Warn("api: decrypt secret for job", "job", dbJob.GetId(), "secret", secret.GetName(), "err", err)
			continue
		}
		plaintext[secret.GetName()] = value
		decrypted++
	}
	if decrypted > 0 && s.metrics != nil {
		s.metrics.AddSecretsDecrypted(decrypted)
	}
	if len(plaintext) > 0 {
		apiJob.Secrets = plaintext
	}
}

// pipelineSecretSources fetches the pipeline's named secret sources (F-21.1.3)
// as a name -> source map, for resolving a sourced variable. It is best-effort:
// a pipeline that cannot be read (it was deleted, or the Database client is
// unavailable) yields an empty map, so a sourced variable simply resolves to
// nothing rather than failing the dispatch.
func (s *GRPCServer) pipelineSecretSources(ctx context.Context, pipelineID int64) map[string]*dbpb.SecretSource {
	if s.db == nil {
		return nil
	}
	pipeline, err := s.db.GetPipeline(ctx, &dbpb.GetPipelineRequest{Id: pipelineID})
	if err != nil {
		s.logger.Warn("api: fetch pipeline for variable sources", "pipeline", pipelineID, "err", err)
		return nil
	}
	sources := make(map[string]*dbpb.SecretSource, len(pipeline.GetSecretSources()))
	for _, src := range pipeline.GetSecretSources() {
		sources[src.GetName()] = src
	}
	return sources
}

// resolveVariableValue resolves a single variable (F-21.1.3) to its concrete
// value. A plain variable is its value as-is; an encrypted variable is
// decrypted (with the configured key); a sourced variable is resolved through
// the pipeline's named secret source (the built-in AES store decrypts the
// source's path; an external store such as Vault / OpenBao is not yet
// implemented and yields an empty value). The second return reports whether the
// variable is masked (its value is not a plain string), so the caller can
// redact the resolved plaintext from the job's logs. A variable that cannot be
// resolved (no secret store, a missing source, a failed decrypt) yields an
// empty value and is not masked.
func (s *GRPCServer) resolveVariableValue(ctx context.Context, dbJob *dbpb.Job, v *dbpb.Variable, sources map[string]*dbpb.SecretSource) (string, bool) {
	switch v.GetShape() {
	case dbpb.VariableShape_VARIABLE_PLAIN:
		return v.GetPlain(), false
	case dbpb.VariableShape_VARIABLE_ENCRYPTED:
		if s.secretStore == nil {
			return "", false
		}
		decrypted, err := s.secretStore.Decrypt(ctx, v.GetEncrypted())
		if err != nil {
			s.logger.Warn("api: decrypt variable for job", "job", dbJob.GetId(), "variable", v.GetName(), "err", err)
			return "", false
		}
		return decrypted, true
	case dbpb.VariableShape_VARIABLE_SECRET_SOURCE:
		return s.resolveSecretSourceValue(ctx, dbJob, v, sources)
	default:
		return "", false
	}
}

// resolveSecretSourceValue resolves a sourced variable (F-21.1.3) to a
// concrete value through the pipeline's named secret source. The source's kind
// selects the backend: the built-in AES store (the default) decrypts the
// source's path as a ciphertext; an external store (Vault / OpenBao) is not
// yet implemented and yields an empty value (logged). A missing or
// unresolvable source yields an empty value (logged), so the variable is
// simply absent from the run params rather than failing the dispatch.
func (s *GRPCServer) resolveSecretSourceValue(ctx context.Context, dbJob *dbpb.Job, v *dbpb.Variable, sources map[string]*dbpb.SecretSource) (string, bool) {
	source, ok := sources[v.GetSecretSource()]
	if !ok {
		s.logger.Warn("api: unknown secret source for variable", "job", dbJob.GetId(), "variable", v.GetName(), "source", v.GetSecretSource())
		return "", false
	}
	kind := source.GetKind()
	if kind == "" {
		kind = string(secrets.StoreKindAES)
	}
	switch secrets.StoreKind(kind) {
	case secrets.StoreKindAES, "":
		if s.secretStore == nil {
			return "", false
		}
		decrypted, err := s.secretStore.Decrypt(ctx, source.GetPath())
		if err != nil {
			s.logger.Warn("api: resolve secret source for variable", "job", dbJob.GetId(), "variable", v.GetName(), "source", source.GetName(), "err", err)
			return "", false
		}
		// Vault (F-21.4): the path decrypts to a JSON object of key -> value;
		// the variable's key selects the value within it.
		obj, objErr := aesVaultObject(decrypted)
		if objErr != nil {
			s.logger.Warn("api: vault source path is not a JSON object", "job", dbJob.GetId(), "source", source.GetName(), "err", objErr)
			return "", false
		}
		val, ok := obj[v.GetKey()]
		if !ok {
			s.logger.Warn("api: vault key not found", "job", dbJob.GetId(), "source", source.GetName(), "key", v.GetKey())
			return "", false
		}
		return val, true
	case secrets.StoreKindVault, secrets.StoreKindOpenBao:
		s.logger.Warn("api: secret source kind not implemented", "job", dbJob.GetId(), "variable", v.GetName(), "source", source.GetName(), "kind", kind)
		return "", false
	default:
		s.logger.Warn("api: unknown secret source kind", "job", dbJob.GetId(), "variable", v.GetName(), "source", source.GetName(), "kind", kind)
		return "", false
	}
}

// needSources reports whether the job's effective variables (its stored
// variables plus its vault imports, F-21.4) include anything that needs the
// pipeline's named secret sources to resolve: a sourced variable, or a vault
// import (an every-key vault import is expanded into sourced variables at
// dispatch). A job with none of these does not need the sources fetched.
func needSources(dbJob *dbpb.Job) bool {
	for _, v := range dbJob.GetVariables() {
		if v.GetShape() == dbpb.VariableShape_VARIABLE_SECRET_SOURCE {
			return true
		}
	}
	return len(dbJob.GetVaultImports()) > 0
}

// collectEffectiveVariables gathers the job's effective variables (F-21.1.3 /
// F-21.4): its stored variables plus the variables its every-key vault imports
// expand into (one VARIABLE_SECRET_SOURCE variable per vault key). It returns
// the gathered variables and the pipeline's named secret sources (needed to
// resolve the sourced ones; nil when the job needs none).
func (s *GRPCServer) collectEffectiveVariables(ctx context.Context, dbJob *dbpb.Job) ([]*dbpb.Variable, map[string]*dbpb.SecretSource) {
	variables := dbJob.GetVariables()
	var sources map[string]*dbpb.SecretSource
	if needSources(dbJob) {
		sources = s.pipelineSecretSources(ctx, dbJob.GetPipelineId())
	}
	for _, imp := range dbJob.GetVaultImports() {
		variables = append(variables, s.expandVaultImport(ctx, dbJob, imp, sources)...)
	}
	return variables, sources
}

// expandVaultImport expands an every-key vault import (F-21.4) into one
// VARIABLE_SECRET_SOURCE variable per key in the named secret source (the
// vault's values, as masked variables). The source's kind selects the backend:
// the built-in AES store (the default) decrypts the source's path as a JSON
// object of key -> value and emits one variable per key; an external store
// (Vault / OpenBao) is not yet implemented and yields no variables (logged).
// A missing or unreadable source yields no variables (logged), so the import
// is simply absent from the run params rather than failing the dispatch.
func (s *GRPCServer) expandVaultImport(ctx context.Context, dbJob *dbpb.Job, imp *dbpb.VaultImport, sources map[string]*dbpb.SecretSource) []*dbpb.Variable {
	source, ok := sources[imp.GetSource()]
	if !ok {
		s.logger.Warn("api: unknown vault for import", "job", dbJob.GetId(), "vault", imp.GetSource())
		return nil
	}
	kind := source.GetKind()
	if kind == "" {
		kind = string(secrets.StoreKindAES)
	}
	switch secrets.StoreKind(kind) {
	case secrets.StoreKindAES, "":
		if s.secretStore == nil {
			return nil
		}
		// The AES-kind vault stores its values as a JSON object (key -> value)
		// in the source's path (ciphertext). Enumerate the keys and emit one
		// variable per key; each resolves through resolveSecretSourceValue.
		decrypted, err := s.secretStore.Decrypt(ctx, source.GetPath())
		if err != nil {
			s.logger.Warn("api: decrypt vault for import", "job", dbJob.GetId(), "vault", imp.GetSource(), "err", err)
			return nil
		}
		obj, objErr := aesVaultObject(decrypted)
		if objErr != nil {
			s.logger.Warn("api: vault source path is not a JSON object", "job", dbJob.GetId(), "vault", imp.GetSource(), "err", objErr)
			return nil
		}
		keys := make([]string, 0, len(obj))
		for k := range obj {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]*dbpb.Variable, 0, len(keys))
		for _, key := range keys {
			out = append(out, &dbpb.Variable{
				Name:         key,
				Shape:        dbpb.VariableShape_VARIABLE_SECRET_SOURCE,
				SecretSource: imp.GetSource(),
				Key:          key,
			})
		}
		return out
	case secrets.StoreKindVault, secrets.StoreKindOpenBao:
		s.logger.Warn("api: vault import kind not implemented", "job", dbJob.GetId(), "vault", imp.GetSource(), "kind", kind)
		return nil
	default:
		s.logger.Warn("api: unknown vault import kind", "job", dbJob.GetId(), "vault", imp.GetSource(), "kind", kind)
		return nil
	}
}

// aesVaultObject parses a decrypted AES-vault source path as a JSON object of
// key -> value (F-21.4). It is how an every-key vault import enumerates the
// vault's keys and how a per-key sourced variable selects its value. A legacy
// path that decrypts to a plain (non-object) value is an error here (it is
// handled separately by resolveSecretSourceValue's no-key branch).
func aesVaultObject(raw string) (map[string]string, error) {
	var obj map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return nil, fmt.Errorf("expected a JSON object of key -> value: %w", err)
	}
	out := make(map[string]string, len(obj))
	for k, v := range obj {
		switch sv := v.(type) {
		case string:
			out[k] = sv
		case float64:
			out[k] = strconv.FormatFloat(sv, 'f', -1, 64)
		case bool:
			out[k] = strconv.FormatBool(sv)
		default:
			b, _ := json.Marshal(v)
			out[k] = string(b)
		}
	}
	return out, nil
}

// resolveVariables resolves the job's effective variables (F-21.1.3 / F-21.4)
// into the run's parameters so a step's spec can reference them as
// `{{ .params.name }}`. The effective variables are the job's stored variables
// plus the variables its every-key vault imports expand into (one per vault
// key). Each variable is resolved to its concrete value (plain as-is, encrypted
// decrypted, sourced through the pipeline's named secret source) and merged
// into the job's run params (a variable's value wins over a run parameter of
// the same name, since a variable is a more specific value for this job). The
// function returns the plaintexts of the masked variables (encrypted, sourced,
// or vault-derived) so the caller can redact them from the job's logs. A job
// with no variables is left unchanged.
func (s *GRPCServer) resolveVariables(ctx context.Context, apiJob *apipb.Job, dbJob *dbpb.Job) []string {
	variables, sources := s.collectEffectiveVariables(ctx, dbJob)
	if len(variables) == 0 {
		return nil
	}
	params := apiJob.GetRunParams()
	merged := make(map[string]string, len(params)+len(variables))
	for k, v := range params {
		merged[k] = v
	}
	var masked []string
	for _, v := range variables {
		name := v.GetName()
		if name == "" {
			continue
		}
		value, isMasked := s.resolveVariableValue(ctx, dbJob, v, sources)
		if value == "" && !isMasked {
			// A variable that could not be resolved (no store, a missing
			// source, a failed decrypt) is left out of the run params.
			continue
		}
		merged[name] = value
		if isMasked && value != "" {
			masked = append(masked, value)
		}
	}
	if len(merged) > 0 {
		apiJob.RunParams = merged
	}
	return masked
}

// maskedVariableValues resolves the job's masked variables (F-21.1.3 / F-21.4)
// to their plaintexts, for log redaction. It considers the job's effective
// variables (its stored variables plus the variables its vault imports expand
// into) and returns only the masked plaintexts (the values to redact from the
// job's logs). A job with no variables, or no masked variables that resolve,
// yields nil.
func (s *GRPCServer) maskedVariableValues(ctx context.Context, dbJob *dbpb.Job) []string {
	variables, sources := s.collectEffectiveVariables(ctx, dbJob)
	if len(variables) == 0 {
		return nil
	}
	var masked []string
	for _, v := range variables {
		value, isMasked := s.resolveVariableValue(ctx, dbJob, v, sources)
		if isMasked && value != "" {
			masked = append(masked, value)
		}
	}
	return masked
}

// secretRedactor replaces a job's secret plaintext values in log output so the
// plaintext is never persisted to the artifacts store or fanned out to the UI
// (F-12). The API is the only component that holds the key, so it is the only
// place that can both decrypt the ciphertexts (to know the plaintext to look
// for) and redact them. A nil redactor (a job with no secrets, or no secrets
// key configured) leaves the output unchanged.
type secretRedactor struct {
	// values are the secret plaintexts to redact, sorted longest-first so a
	// value that is a substring of a longer one is not partially redacted
	// before the longer one is.
	values []string
}

// redact replaces every occurrence of a secret plaintext in data with a
// redaction marker. A nil receiver is a no-op.
func (r *secretRedactor) redact(data []byte) []byte {
	if r == nil || len(r.values) == 0 {
		return data
	}
	out := string(data)
	for _, v := range r.values {
		if v == "" {
			continue
		}
		out = strings.ReplaceAll(out, v, "[REDACTED]")
	}
	return []byte(out)
}

// secretRedactorFor fetches the job and returns a redactor for its secret
// plaintexts (F-12). A job with no secrets (or a nil secret store) yields a
// nil redactor (no redaction needed). A ciphertext that fails to decrypt is
// logged and skipped: without the plaintext there is nothing to redact.
func (s *GRPCServer) secretRedactorFor(ctx context.Context, jobID int64) *secretRedactor {
	if s.secretStore == nil {
		return nil
	}
	job, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: jobID})
	if err != nil {
		s.logger.Warn("api: fetch job for log redaction", "job", jobID, "err", err)
		return nil
	}
	values := make([]string, 0, len(job.GetSecrets()))
	for _, secret := range job.GetSecrets() {
		value, err := s.secretStore.Decrypt(ctx, secret.GetEncrypted())
		if err != nil {
			s.logger.Warn("api: decrypt secret for log redaction", "job", jobID, "secret", secret.GetName(), "err", err)
			continue
		}
		if value != "" {
			values = append(values, value)
		}
	}
	// The job's masked variables (F-21.1.3) are redacted too: their plaintexts
	// are resolved the same way as secrets (decrypted, or resolved through the
	// pipeline's named secret source) and must not leak into the job's logs.
	values = append(values, s.maskedVariableValues(ctx, job)...)
	if len(values) == 0 {
		return nil
	}
	sort.Slice(values, func(i, j int) bool { return len(values[i]) > len(values[j]) })
	return &secretRedactor{values: values}
}

// upstreamJobsFor gathers the status and outputs of the jobs job depends on
// (F-06) so a step's condition can reference them. It PREFERS the job's
// dependency observations (F-22) — the terminal outcomes the scheduler's
// dependency resolver captured and persisted at release time, keyed by the
// dependency's stable key — because a released job's depends_on is CLEARED,
// leaving the observations as the only durable record of how the dependencies
// ended (essential for a branch job's {{ .deps.<key>.status }} routing).
// Without observations it falls back to a LIVE scan of the (uncleared)
// depends_on list — the pre-F-22 behavior for jobs the resolver has not yet
// processed. Best-effort: a dependency that cannot be read is omitted rather
// than failing the dispatch, and a job with no dependencies yields nil.
func (s *GRPCServer) upstreamJobsFor(ctx context.Context, job *apipb.Job) []*dbpb.UpstreamJob {
	if obs := job.GetDependencyObservations(); len(obs) > 0 {
		upstream := make([]*dbpb.UpstreamJob, 0, len(obs))
		for _, o := range obs {
			// The display name is cosmetic — the condition context keys the
			// observation by the dependency's stable key (F-22).
			upstream = append(upstream, &dbpb.UpstreamJob{
				Key:     o.GetKey(),
				Name:    o.GetKey(),
				Status:  o.GetStatus(),
				Outputs: o.GetOutputs(),
			})
		}
		return upstream
	}
	ids := job.GetDependsOn()
	if len(ids) == 0 {
		return nil
	}
	upstream := make([]*dbpb.UpstreamJob, 0, len(ids))
	for _, id := range ids {
		dep, err := s.db.GetJob(ctx, &dbpb.GetJobRequest{Id: id})
		if err != nil {
			s.logger.Warn("api: read upstream job for condition context", "job", job.GetId(), "depends_on", id, "err", err)
			continue
		}
		upstream = append(upstream, &dbpb.UpstreamJob{
			Id:      dep.GetId(),
			Name:    dep.GetName(),
			Status:  dep.GetStatus(),
			Outputs: dep.GetOutputs(),
		})
	}
	return upstream
}

// publish sends an event to the hub, if one is configured. A job status
// change frees or takes a concurrency slot (F-16), so it also refreshes the
// pending queue for the UI (best-effort and async, so a slow database never
// blocks the status event).
func (s *GRPCServer) publish(ev Event) {
	if s.hub == nil {
		return
	}
	s.hub.Publish(ev)
	if ev.Type == EventJobStatus && s.db != nil {
		go s.publishQueueRefresh()
	}
}

// publishQueueRefresh reads the current pending queue (F-16) and publishes it
// as a queue event. It is best-effort: a failure to read the queue is
// silently dropped (the UI resynchronizes from the snapshot on reconnect).
func (s *GRPCServer) publishQueueRefresh() {
	if s.hub == nil || s.db == nil {
		return
	}
	queue, err := s.db.GetQueueStatus(context.Background(), &dbpb.GetQueueStatusRequest{})
	if err != nil {
		return
	}
	s.hub.Publish(Event{Type: EventQueue, Queue: queue})
}
