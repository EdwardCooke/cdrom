package idp

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"cdrom/internal/audit"
	"cdrom/internal/config"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
	"cdrom/internal/metrics"
)

// codeTTL is how long an issued authorization code stays valid.
const codeTTL = 10 * time.Minute

// defaultSubject is the OIDC subject issued when the authorization request
// does not specify one.
const defaultSubject = "dev-user"

// authCode is a single-use authorization code handed to the client at the
// authorization endpoint and exchanged for tokens at the token endpoint.
type authCode struct {
	code          string
	clientID      string
	redirectURI   string
	codeChallenge string // empty when PKCE was not used
	subject       string
	name          string
	email         string
	// roles are SIMULATED claim-derived roles the dev shim (?roles=a,b,c)
	// stamps onto the issued token — modeling a CORPORATE ISSUER that signs
	// for its own personnel with group claims (the built-in IdP never does
	// this for real logins; its tokens carry the row's roles). Dev-tooling
	// affordance: it powers the admission gate's JIT demos/tests.
	roles     []string
	createdAt time.Time
}

// AuthCodeStore persists the IdP's single-use OIDC authorization codes so
// that the /auth request that mints a code and the /token request that
// redeems it can be served by different IdP replicas. The production
// implementation stores codes in the Database service; tests use an
// in-memory implementation.
type AuthCodeStore interface {
	// Store persists a newly minted authorization code.
	Store(ctx context.Context, code *authCode) error
	// Consume atomically fetches and deletes a code so it can be redeemed by
	// at most one replica. A missing code returns an error with
	// status.Code == codes.NotFound.
	Consume(ctx context.Context, code string) (*authCode, error)
	// Prune drops codes created before the given instant.
	Prune(ctx context.Context, before time.Time) error
}

// dbAuthCodeStore is an AuthCodeStore backed by the Database service.
type dbAuthCodeStore struct {
	db dbpb.DatabaseClient
}

func (s *dbAuthCodeStore) Store(ctx context.Context, code *authCode) error {
	req := &dbpb.StoreIDPAuthCodeRequest{Code: &dbpb.IDPAuthCode{
		Code:          code.code,
		ClientId:      code.clientID,
		RedirectUri:   code.redirectURI,
		CodeChallenge: code.codeChallenge,
		Subject:       code.subject,
		Name:          code.name,
		Email:         code.email,
		Roles:         code.roles,
		CreatedAt:     timestamppb.New(code.createdAt),
	}}
	if _, err := s.db.StoreIDPAuthCode(ctx, req); err != nil {
		return fmt.Errorf("idp: store auth code: %w", err)
	}
	return nil
}

func (s *dbAuthCodeStore) Consume(ctx context.Context, code string) (*authCode, error) {
	resp, err := s.db.ConsumeIDPAuthCode(ctx, &dbpb.ConsumeIDPAuthCodeRequest{Code: code})
	if err != nil {
		return nil, err
	}
	c := resp
	return &authCode{
		code:          c.GetCode(),
		clientID:      c.GetClientId(),
		redirectURI:   c.GetRedirectUri(),
		codeChallenge: c.GetCodeChallenge(),
		subject:       c.GetSubject(),
		name:          c.GetName(),
		email:         c.GetEmail(),
		roles:         c.GetRoles(),
		createdAt:     time.Now(),
	}, nil
}

func (s *dbAuthCodeStore) Prune(ctx context.Context, before time.Time) error {
	_, err := s.db.PruneIDPAuthCodes(ctx, &dbpb.PruneIDPAuthCodesRequest{CreatedBefore: timestamppb.New(before)})
	if err != nil {
		return fmt.Errorf("idp: prune auth codes: %w", err)
	}
	return nil
}

// Server is the local OIDC identity provider's HTTP handler. It serves the
// standard OIDC surface: the discovery document, the JWKS, the authorization
// endpoint (authorization-code + PKCE), and the token endpoint (the
// authorization_code grant). The IdP's API-only operations (minting job tokens
// and managing the user directory) are served over gRPC by GRPCServer, because
// they are called only by the API, which authenticates with its mTLS client
// certificate.
type Server struct {
	cfg     config.IdPConfig
	issuer  string
	km      *KeyManager
	codes   AuthCodeStore
	logger  *slog.Logger
	metrics *metrics.IDPMetrics
	// scimAuthorizer resolves SCIM callers against the database-held key pool
	// (F-28.2, Slice 3). Attached by cmd/idp when the SCIM surface is enabled;
	// when nil the guarded surface denies every request (deny by default).
	scimAuthorizer scimAuthorizer
	// scimUsers is the user directory the SCIM /Users resource (F-28.4,
	// Slice 2) manages. Attached by cmd/idp; when nil the /Users routes
	// answer 503 (the surface is mounted but its backing is unwired — a
	// misconfiguration, degraded rather than guessed at).
	scimUsers UserStore
	// scimGroups is the group directory the SCIM /Groups resource (F-28.5,
	// Slice 2) manages. Attached by cmd/idp; when nil the /Groups routes
	// answer 503 (same degradation posture as scimUsers).
	scimGroups GroupStore
	// scimUsersAuditor records SCIM /Users mutations (F-15, F-28.4 Slice 2),
	// attributed to the presenting connector. May be nil (mutations then
	// skip the durable audit copy — unit tests without an audit sink). The
	// /Groups resource (F-28.5) SHARES this auditor (one recorder for the
	// whole SCIM surface, distinguished by Action/target kind).
	scimUsersAuditor scimAuditor
	// bgc coins break-glass admins (F-28.3, Slice 3). Attached by cmd/idp;
	// when nil the /emergency/break-glass route denies every request.
	bgc breakGlassCoiner
	// bgUsers is the user store the break-glass HYGIENE SWEEP operates on
	// (retiring expired credentials). May be nil (sweep is a no-op).
	bgUsers UserStore
	// bgRoots is the TRUSTED ROOT-CERTIFICATE pool the break-glass peer-chain
	// check verifies presenters against (the CA bundle; nil when TLS is not
	// configured — the route then denies uniformly).
	bgRoots *x509.CertPool
	// bgAuditor records break-glass invocations (F-15). May be nil (unit
	// tests without an audit sink).
	bgAuditor *audit.Recorder
	// db is the IdP's shared Database client (attached by cmd/idp). The
	// SCIM group→role mapping applicator (F-28.5, Slice 3) walks it for the
	// role catalog, the scim_group binding lane, and role-change
	// publication. When nil the applicator declines (logged) — the group
	// RESOURCE still functions, its groups simply derive no roles.
	db dbpb.DatabaseClient
	// agCache is the applicator's approval-group name-set cache (F-28.5
	// stretch — instance-scoped so isolated test worlds never share state).
	agCache *scimAGCache
	// oidcUsers resolves a shim subject to its numeric user id at grant
	// time (the user_id claim the API keys bindings on). Nil in tests that
	// don't wire a directory — the claim is then simply omitted.
	oidcUsers UserStore
}

// SetDatabaseClient attaches the shared Database client the group→role
// mapping applicator (F-28.5, Slice 3) needs. Called by cmd/idp at boot.
func (s *Server) SetDatabaseClient(db dbpb.DatabaseClient) {
	s.db = db
}

// SetOIDCUserDirectory attaches the user directory the /auth grant consults
// to stamp the numeric user_id claim for a KNOWN subject (bindings key on
// it). Called by cmd/idp at boot; nil-safe (claim omitted when unwired).
func (s *Server) SetOIDCUserDirectory(store UserStore) {
	s.oidcUsers = store
}

// NewServer creates the IdP HTTP server over the given key manager and
// authorization-code store.
func NewServer(cfg config.IdPConfig, km *KeyManager, codes AuthCodeStore, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		cfg:     cfg,
		issuer:  cfg.EffectiveIssuer(),
		km:      km,
		codes:   codes,
		logger:  logger,
		agCache: &scimAGCache{},
	}
}

// SetMetrics attaches the IdP's Prometheus metric set (F-20). The HTTP OIDC
// surface uses it to count the UI tokens minted by the authorization_code
// grant. When left nil (metrics disabled) it is a no-op.
func (s *Server) SetMetrics(m *metrics.IDPMetrics) {
	s.metrics = m
}

// SetScimAuthorizer attaches the SCIM caller-authenticator (F-28.2,
// Slice 3). Until attached, the guarded /scim/v2 surface denies every
// request.
func (s *Server) SetScimAuthorizer(a scimAuthorizer) {
	s.scimAuthorizer = a
}

// SetScimUserBacking attaches the user directory (and, optionally, the audit
// recorder) the SCIM /Users resource (F-28.4, Slice 2) manages. Until the
// directory is attached, the /Users routes degrade to 503.
func (s *Server) SetScimUserBacking(store UserStore, auditor scimAuditor) {
	s.scimUsers = store
	s.scimUsersAuditor = auditor
}

// SetScimGroupBacking attaches the group directory the SCIM /Groups resource
// (F-28.5, Slice 2) manages. Until the directory is attached, the /Groups
// routes degrade to 503. The AUDITOR is shared with the /Users resource (the
// SetScimUserBacking attachment) — this setter deliberately does not touch
// it, so the group surface can be wired independently of the user surface.
func (s *Server) SetScimGroupBacking(store GroupStore) {
	s.scimGroups = store
}

// Handler builds the IdP's HTTP handler (the OIDC surface, plus the SCIM
// provisioning surface when idp.scim.enabled — F-28.1).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", s.handleDiscovery)
	mux.HandleFunc("GET /jwks", s.handleJWKS)
	mux.HandleFunc("GET /auth", s.handleAuthorize)
	mux.HandleFunc("POST /token", s.handleToken)
	// Break-glass escape hatch (F-28.3, Slice 3): mounted unconditionally so
	// the ROUTE always exists (predictable drill); the HANDLER enforces the
	// method, the enablement toggle, and the mTLS peer-chain check —
	// denying uniformly (403) at every rung, so no probe (wrong method,
	// no cert, disabled toggle) observes a different answer. Mounted for
	// ALL methods (not "POST …") precisely so the handler, not the mux,
	// produces the denial.
	mux.HandleFunc(breakGlassRoute, s.handleEmergencyBreakGlass)
	if s.cfg.Scim.Enabled {
		s.mountSCIM(mux)
	}
	return mux
}

// StartRotation runs the key-rotation loop, checking every CheckInterval
// whether the current signing key needs rotating. It blocks until ctx is
// cancelled.
func (s *Server) StartRotation(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.CheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.km.RotateIfNeeded()
		}
	}
}

// handleDiscovery serves the OIDC discovery document. The issuer is derived
// from the request (scheme + host) so the document is correct no matter which
// host or port the IdP is reached on.
func (s *Server) handleDiscovery(w http.ResponseWriter, r *http.Request) {
	issuer := s.issuerFor(r)
	doc := map[string]any{
		"issuer":                                issuer,
		"authorization_endpoint":                issuer + "/auth",
		"token_endpoint":                        issuer + "/token",
		"jwks_uri":                              issuer + "/jwks",
		"id_token_signing_alg_values_supported": []string{"RS256"},
		"response_types_supported":              []string{"code"},
		"subject_types_supported":               []string{"public"},
		"scopes_supported":                      []string{"openid", "profile", "email", "offline_access"},
		"code_challenge_methods_supported":      []string{"S256"},
		"token_endpoint_auth_methods_supported": []string{"none"},
	}
	writeJSON(w, http.StatusOK, doc)
}

// issuerFor returns the issuer to advertise for a request: the configured
// issuer when it matches the request host, otherwise the request's own
// scheme + host. Deriving it from the request keeps the discovery document
// and the token iss claim consistent with the host the client actually used.
func (s *Server) issuerFor(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if proto := r.Header.Get("X-Forwarded-Proto"); proto != "" {
		scheme = proto
	}
	return scheme + "://" + r.Host
}

// handleJWKS serves the current signing keys (current + not-yet-expired
// predecessors).
func (s *Server) handleJWKS(w http.ResponseWriter, r *http.Request) {
	keys, err := s.km.JWKS()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, jose.JSONWebKeySet{Keys: keys})
}

// handleAuthorize is the authorization endpoint. It validates the request,
// mints a single-use authorization code, and redirects the client back to its
// redirect_uri with the code and the echoed state.
func (s *Server) handleAuthorize(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	redirectURI := q.Get("redirect_uri")
	state := q.Get("state")
	clientID := q.Get("client_id")
	challenge := q.Get("code_challenge")
	challengeMethod := q.Get("code_challenge_method")
	subject := q.Get("user")
	if subject == "" {
		subject = defaultSubject
	}
	// DEV SHIM AFFORDANCE: simulate a corporate issuer's GROUP CLAIMS by
	// stamping simulated roles onto the issued token (?roles=a,b,c). Real
	// sign-ins (username/password) never carry simulated claims — the gate's
	// JIT demos ride this because the built-in IdP signs only for its own
	// registered users.
	var simRoles []string
	if rv := q.Get("roles"); rv != "" {
		for _, piece := range strings.Split(rv, ",") {
			if p := strings.TrimSpace(piece); p != "" {
				simRoles = append(simRoles, p)
			}
		}
	}
	if redirectURI == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "redirect_uri is required"})
		return
	}
	if challengeMethod != "" && challengeMethod != "S256" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unsupported code_challenge_method"})
		return
	}

	code, err := randomToken(24)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	// Prune expired codes opportunistically, then store the new one. The
	// synthesized identity treats the subject AS the username (F-28.4): no
	// fabricated email domain (previously "<subject>@example.com").
	_ = s.codes.Prune(r.Context(), time.Now().Add(-codeTTL))
	if err := s.codes.Store(r.Context(), &authCode{
		code:          code,
		clientID:      clientID,
		redirectURI:   redirectURI,
		codeChallenge: challenge,
		subject:       subject,
		name:          subject,
		email:         "",
		roles:         simRoles,
		createdAt:     time.Now(),
	}); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	loc, err := url.Parse(redirectURI)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid redirect_uri"})
		return
	}
	vals := loc.Query()
	vals.Set("code", code)
	if state != "" {
		vals.Set("state", state)
	}
	loc.RawQuery = vals.Encode()
	s.logger.Info("idp: issued authorization code", "client", clientID, "user", subject)
	http.Redirect(w, r, loc.String(), http.StatusFound)
}

// handleToken is the token endpoint. It exchanges an authorization code for
// an ID token (verifying PKCE when a challenge was provided).
func (s *Server) handleToken(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid form"})
		return
	}
	switch r.FormValue("grant_type") {
	case "authorization_code":
		if err := s.handleAuthCodeGrant(w, r); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		}
		return
	case "refresh_token":
		if err := s.handleRefreshGrant(w, r); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		}
		return
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unsupported grant_type"})
		return
	}
}

// handleAuthCodeGrant exchanges an authorization code for an ID token
// (verifying PKCE when a challenge was provided).
func (s *Server) handleAuthCodeGrant(w http.ResponseWriter, r *http.Request) error {
	code := r.FormValue("code")
	clientID := r.FormValue("client_id")
	redirectURI := r.FormValue("redirect_uri")
	verifier := r.FormValue("code_verifier")

	// Consume the code atomically (single use). A missing code is a NotFound.
	ac, err := s.codes.Consume(r.Context(), code)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return fmt.Errorf("invalid authorization code")
		}
		return fmt.Errorf("consume authorization code: %w", err)
	}
	if ac.clientID != clientID || ac.redirectURI != redirectURI {
		return fmt.Errorf("client/redirect mismatch")
	}
	if ac.codeChallenge != "" {
		if verifier == "" || !verifyPKCE(ac.codeChallenge, verifier) {
			return fmt.Errorf("PKCE verification failed")
		}
	}

	now := time.Now()
	claims := map[string]any{
		"iss":   s.issuerFor(r),
		"sub":   ac.subject,
		"aud":   clientID,
		"exp":   now.Add(s.cfg.TokenLifetime).Unix(),
		"iat":   now.Unix(),
		"name":  ac.name,
		"email": ac.email,
	}
	// Known subjects carry their numeric user_id (the binding principal id);
	// unknown shim subjects (JIT births) omit it — the admission gate
	// provisions them and later tokens resolve.
	if s.oidcUsers != nil {
		if u, err := s.oidcUsers.GetByUsername(r.Context(), ac.subject, false); err == nil && u.ID != "" {
			claims["user_id"] = u.ID
		}
	}
	if len(ac.roles) > 0 {
		// Simulated corporate claims (the dev shim's ?roles= — see authCode).
		claims["roles"] = ac.roles
	}
	idToken, err := s.km.Sign(claims)
	if err != nil {
		return fmt.Errorf("sign id token: %w", err)
	}
	// The access token is a real signed JWT carrying the same claims as the
	// id token, so clients can present it as `Authorization: Bearer <token>`
	// to the API, which verifies it against the IdP's JWKS. This is what lets
	// clients (curl, the UI) authenticate without a session cookie.
	accessToken, err := s.km.Sign(claims)
	if err != nil {
		return fmt.Errorf("sign access token: %w", err)
	}
	refresh, err := s.mintShimRefreshToken(r, ac.subject, clientID, claims)
	if err != nil {
		return fmt.Errorf("sign refresh token: %w", err)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token":  accessToken,
		"token_type":    "Bearer",
		"expires_in":    int(s.cfg.TokenLifetime.Seconds()),
		"id_token":      idToken,
		"refresh_token": refresh,
	})
	if s.metrics != nil {
		s.metrics.RecordTokenMinted("ui")
	}
	return nil
}

// handleRefreshGrant trades a refresh token for a fresh access token.
// Stateless: the refresh token is a signed JWT (typ=refresh) carrying the
// subject; the grant re-mints access + refresh tokens for it. The subject
// is the username (the shim's identity); no directory re-read happens here
// (the gRPC Refresh RPC does that for username/password sessions).
func (s *Server) handleRefreshGrant(w http.ResponseWriter, r *http.Request) error {
	refreshToken := r.FormValue("refresh_token")
	clientID := r.FormValue("client_id")
	if refreshToken == "" || clientID == "" {
		return fmt.Errorf("refresh_token and client_id are required")
	}
	claims, err := s.km.Verify(refreshToken)
	if err != nil {
		return fmt.Errorf("invalid refresh token")
	}
	if claims["typ"] != "refresh" {
		return fmt.Errorf("not a refresh token")
	}
	subject, _ := claims["sub"].(string)
	if subject == "" {
		return fmt.Errorf("refresh token has no subject")
	}
	now := time.Now()
	accessClaims := map[string]any{
		"iss":   s.issuerFor(r),
		"sub":   subject,
		"aud":   clientID,
		"exp":   now.Add(s.cfg.TokenLifetime).Unix(),
		"iat":   now.Unix(),
		"name":  subject,
		"email": "",
	}
	if uid, ok := claims["user_id"].(string); ok && uid != "" {
		accessClaims["user_id"] = uid
	}
	if roles, ok := claims["roles"].([]any); ok && len(roles) > 0 {
		accessClaims["roles"] = roles
	}
	idToken, err := s.km.Sign(accessClaims)
	if err != nil {
		return fmt.Errorf("sign id token: %w", err)
	}
	accessToken, err := s.km.Sign(accessClaims)
	if err != nil {
		return fmt.Errorf("sign access token: %w", err)
	}
	refresh, err := s.mintShimRefreshToken(r, subject, clientID, claims)
	if err != nil {
		return fmt.Errorf("sign refresh token: %w", err)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token":  accessToken,
		"token_type":    "Bearer",
		"expires_in":    int(s.cfg.TokenLifetime.Seconds()),
		"id_token":      idToken,
		"refresh_token": refresh,
	})
	if s.metrics != nil {
		s.metrics.RecordTokenMinted("ui")
	}
	return nil
}

// mintShimRefreshToken signs a refresh token for the shim subject (the
// /auth grant's identity), preserving user_id/roles from the presented
// token when present.
func (s *Server) mintShimRefreshToken(r *http.Request, subject, clientID string, prior map[string]any) (string, error) {
	jti, err := randomToken(16)
	if err != nil {
		return "", err
	}
	claims := map[string]any{
		"iss": s.issuerFor(r),
		"sub": subject,
		"aud": clientID,
		"typ": "refresh",
		"jti": jti,
		"exp": time.Now().Add(s.cfg.EffectiveRefreshTokenLifetime()).Unix(),
		"iat": time.Now().Unix(),
	}
	if uid, ok := prior["user_id"].(string); ok && uid != "" {
		claims["user_id"] = uid
	}
	switch roles := prior["roles"].(type) {
	case []string:
		if len(roles) > 0 {
			claims["roles"] = roles
		}
	case []any:
		if len(roles) > 0 {
			claims["roles"] = roles
		}
	}
	return s.km.Sign(claims)
}

// verifyPKCE reports whether verifier produces the S256 challenge.
func verifyPKCE(challenge, verifier string) bool {
	sum := sha256.Sum256([]byte(verifier))
	computed := base64.RawURLEncoding.EncodeToString(sum[:])
	return subtle.ConstantTimeCompare([]byte(computed), []byte(challenge)) == 1
}

// randomToken returns a URL-safe hex random string of n bytes.
func randomToken(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("idp: generate token: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	// Disable HTML escaping (see the API's writeJSON): values like SCIM
	// keys carry & and friends verbatim.
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(value)
}
