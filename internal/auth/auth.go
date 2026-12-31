// Package auth implements OIDC authentication for the API's UI-facing HTTP
// surface and its WebSocket endpoint.
//
// The API is a pure token verifier. The client (the UI, curl, or any other
// HTTP client) performs the OIDC authorization-code + PKCE flow against the
// identity provider itself — using the discovery document the API serves at
// /api/auth/oidc — receives an OAuth token, and presents it on every API and
// WebSocket request as `Authorization: Bearer <token>`. The API verifies that
// token against the IdP's JWKS (signature, issuer, audience, and expiry) and,
// when valid, extracts the authenticated user from its claims. There is no
// server-side session cookie and no server-side code exchange, which is what
// makes it easy for clients (curl, the UI) to authenticate with the token
// they already hold.
//
// Authentication is disabled by default so a local run works with no identity
// provider; enable it via the config (auth.enabled) for deployments that need
// it.
package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	oidc "github.com/coreos/go-oidc/v3/oidc"

	"cdrom/internal/config"
)

// Auth bundles the OIDC providers (token verifiers) for the API's HTTP
// surface. It is always non-nil; when authentication is disabled Providers
// is empty and Enabled reports false. A presented token is accepted when
// ANY provider verifies it. It may also carry an API-key verifier (F-25),
// which authenticates `Authorization: Bearer <username>:<apikey>` credentials
// in place of a JWT, and a service-account verifier (F-26), which
// authenticates `Authorization: Bearer <login-name>:cdrom-sa-…` credentials.
type Auth struct {
	// Providers holds one Provider per configured OIDC provider, in
	// verification order (the built-in IdP provider first, then external
	// providers). Empty when auth is disabled.
	Providers []*Provider
	// idpProvider is the built-in IdP provider (name "idp"): the one the
	// default discovery document describes. Nil when auth is disabled or
	// no IdP provider is configured.
	idpProvider *Provider
	// apiKeys verifies API-key credentials (F-25). It is nil when API-key
	// authentication is disabled.
	apiKeys APIKeyVerifier
	// apiKeyEnabled reports whether API-key authentication is active.
	apiKeyEnabled bool
	// serviceAccounts verifies service-account credentials (F-26). It is nil
	// when service-account authentication is disabled.
	serviceAccounts ServiceAccountVerifier
	// serviceAccountEnabled reports whether service-account authentication is
	// active.
	serviceAccountEnabled bool
	// logger records token-exchange/refresh failures (the UI only sees the
	// error text; the log keeps the provider + detail). Nil = slog.Default.
	logger *slog.Logger
	// admissionPolicy, when set, ADJUDICATES every authenticated HUMAN user
	// principal PER REQUEST (F-28.4 Slice 3 — the admission gate): invoked
	// after token verification, before the request proceeds. Service-account
	// principals and the auth-disabled passthrough (synthetic admin) are
	// UNGATED. The implementation must NOT cache (verify-per-request).
	admissionPolicy AdmissionPolicy
}

// AdmissionDecision is the gate's verdict for one presented principal.
type AdmissionDecision struct {
	// Allowed reports whether the principal may proceed.
	Allowed bool
	// Reason is the DISTINCT denial text the middleware renders (403 body)
	// when !Allowed and !InfrastructureFailure.
	Reason string
	// InfrastructureFailure marks a DECISION FAILURE (the adjudicator is
	// unreachable/down) — the middleware fails CLOSED with 503, never 403
	// (a down gate must not masquerade as a denial).
	InfrastructureFailure bool
}

// AdmissionPolicy adjudicates an authenticated HUMAN principal (an OIDC
// token or a user API key) AGAINST THE DIRECTORY, per request. The API wires
// it to the IdP's AdmitPrincipal gRPC (the consolidated gate); the auth
// package itself stays IdP-agnostic.
type AdmissionPolicy func(ctx context.Context, user User) AdmissionDecision

// SetLogger attaches the logger for exchange/refresh diagnostics.
func (a *Auth) SetLogger(l *slog.Logger) {
	if l != nil {
		a.logger = l
	}
}

// log returns the bundle's logger (slog.Default when unset).
func (a *Auth) log() *slog.Logger {
	if a.logger != nil {
		return a.logger
	}
	return slog.Default()
}

// SetAdmissionPolicy attaches the admission gate (F-28.4 Slice 3). When left
// unset (nil) the middleware imposes no gate (today's behavior).
func (a *Auth) SetAdmissionPolicy(p AdmissionPolicy) {
	a.admissionPolicy = p
}

// passAdmission runs the admission gate for a HUMAN principal (no-op when no
// policy is attached). It WRITES the denial/fault response and reports
// whether the request MAY proceed.
func (a *Auth) passAdmission(w http.ResponseWriter, r *http.Request, user User) bool {
	if a.admissionPolicy == nil {
		return true
	}
	decision := a.admissionPolicy(r.Context(), user)
	switch {
	case decision.Allowed:
		return true
	case decision.InfrastructureFailure:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"authentication service unavailable; try again later"}`))
		return false
	default:
		text := decision.Reason
		if text == "" {
			text = "access denied"
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":` + jsonString(text) + `}`))
		return false
	}
}

// jsonString renders s as a JSON string literal (marshaling escapes safely).
func jsonString(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		return `"access denied"`
	}
	return string(b)
}

// APIKeyVerifier authenticates an API-key credential (F-25): it checks a
// presented `username:apikey` credential against the key directory and, on
// success, returns the owner's authenticated user (with the owner's roles)
// carrying the key's pipeline scope. The API implements it as a gRPC proxy to
// the IdP (the real logic lives there).
type APIKeyVerifier interface {
	// Verify checks the presented `username:apikey` credential and returns the
	// owner's authenticated user (with the owner's roles and the key's
	// pipeline scope). A miss (wrong key, unknown user, or a locked-out user)
	// returns an error.
	Verify(ctx context.Context, username, apiKey string) (User, error)
}

// SetAPIKeyVerifier attaches the API-key verifier (F-25) and enables API-key
// authentication on the HTTP surface. When enabled, a bearer credential of the
// form `<username>:cdrom-…` is verified against the key directory instead of
// being treated as a JWT. When left unset (or disabled) API-key credentials
// are not accepted.
func (a *Auth) SetAPIKeyVerifier(v APIKeyVerifier, enabled bool) {
	a.apiKeys = v
	a.apiKeyEnabled = enabled
}

// APIKeyEnabled reports whether API-key authentication is active.
func (a *Auth) APIKeyEnabled() bool {
	return a != nil && a.apiKeyEnabled && a.apiKeys != nil
}

// ServiceAccountVerifier authenticates a service-account credential (F-26): it
// checks a presented `login-name:cdrom-sa-…` credential against the account's
// two key slots (salted hashes) and, on success, returns the account's
// authenticated principal (a service-account kind with the account's roles).
// The API implements it as a gRPC proxy to the IdP (the real logic — salted
// hashing, verification, and lockout — lives there).
type ServiceAccountVerifier interface {
	// Verify checks the presented `login-name:cdrom-sa-…` credential and
	// returns the account's authenticated principal (a service-account kind
	// with the account's roles). A miss (wrong key, unknown account, or a
	// disabled/deleted/locked-out account) returns an error.
	Verify(ctx context.Context, loginName, apiKey string) (User, error)
}

// SetServiceAccountVerifier attaches the service-account verifier (F-26) and
// enables service-account authentication on the HTTP surface. When enabled, a
// bearer credential of the form `<login-name>:cdrom-sa-…` is verified against
// the service-account directory instead of being treated as a JWT or an API
// key. When left unset (or disabled) service-account credentials are not
// accepted.
func (a *Auth) SetServiceAccountVerifier(v ServiceAccountVerifier, enabled bool) {
	a.serviceAccounts = v
	a.serviceAccountEnabled = enabled
}

// ServiceAccountEnabled reports whether service-account authentication is
// active.
func (a *Auth) ServiceAccountEnabled() bool {
	return a != nil && a.serviceAccountEnabled && a.serviceAccounts != nil
}

// New builds the auth components from config. When auth is disabled it
// returns an Auth with no providers. It performs OIDC discovery (a network
// call) when enabled. It uses the default HTTP client; use NewWithClient to
// talk to an IdP that serves TLS.
func New(ctx context.Context, cfg config.AuthConfig) (*Auth, error) {
	return NewWithClient(ctx, cfg, nil)
}

// NewWithClient is New with an explicit HTTP client, used to reach an IdP
// that serves TLS (the client must trust the IdP's CA). A nil client falls
// back to the default.
func NewWithClient(ctx context.Context, cfg config.AuthConfig, httpClient *http.Client) (*Auth, error) {
	if !cfg.Enabled {
		return &Auth{}, nil
	}
	all := cfg.AllProviders()
	providers := make([]*Provider, 0, len(all))
	var idpProvider *Provider
	for _, pcfg := range all {
		provider, err := NewProviderWithClient(ctx, pcfg, httpClient)
		if err != nil {
			return nil, err
		}
		if pcfg.Name == "idp" {
			idpProvider = provider
		}
		providers = append(providers, provider)
	}
	return &Auth{Providers: providers, idpProvider: idpProvider}, nil
}

// Enabled reports whether authentication is active.
func (a *Auth) Enabled() bool {
	return a != nil && len(a.Providers) > 0 && a.Providers[0].Enabled()
}

// IdPProvider returns the built-in IdP provider (name "idp"), or nil when
// auth is disabled or no IdP provider is configured.
func (a *Auth) IdPProvider() *Provider {
	if a == nil {
		return nil
	}
	return a.idpProvider
}

// ProviderByName returns the provider with the given name, or nil when no
// provider carries it.
func (a *Auth) ProviderByName(name string) *Provider {
	if a == nil {
		return nil
	}
	for _, p := range a.Providers {
		if p.Name() == name {
			return p
		}
	}
	return nil
}

// User is the authenticated principal extracted from a verified token (or an
// API key / service-account key).
type User struct {
	Subject string `json:"sub"`
	// Kind is the principal's kind: "user" (a human user, the default when
	// empty) or "service-account" (F-26). It is how the API distinguishes a
	// service-account principal from a human user for authorization (the
	// principal's role bindings are looked up by kind + id).
	Kind string `json:"kind,omitempty"`
	// Username is the principal's unique login identifier (F-28.4). For
	// human user principals it equals the token's subject claim (the IdP
	// stamps `sub` with the username); empty for service accounts.
	Username string `json:"username,omitempty"`
	// UserID is the user's stable NUMERIC identifier (the IdP's `user_id`
	// claim, F-28.4). It is the key for owner-scoped lookups (API keys,
	// role bindings) — distinct from the Subject, which is the username.
	// Empty for service accounts and the synthetic admin.
	UserID string `json:"user_id,omitempty"`
	Name   string `json:"name,omitempty"`
	Email  string `json:"email,omitempty"`
	// Roles are the user's role names, stamped onto the token by the IdP
	// (from the user's registered roles). They are empty when the token was
	// not minted for a registered user (e.g. the local OIDC dev flow).
	Roles []string `json:"roles,omitempty"`
	// PipelineScope is the set of pipeline IDs the authenticated principal is
	// limited to (F-25): it is set when the principal authenticated with an
	// API key (the key's pipeline scope) and is empty otherwise (a JWT
	// principal is not pipeline-scoped). Authorization limits the caller's
	// resource-scoped permissions to these pipelines.
	PipelineScope []uint `json:"pipeline_scope,omitempty"`
	// Claims are the VERBATIM claims of the presented OIDC token (F-27): a
	// claim name → its value(s) (a scalar claim is a one-element slice, a
	// list claim keeps its elements). Captured for JWT principals so the API
	// can (a) honor approval groups whose membership is DERIVED FROM A CLAIM
	// (a group's claim derivation matches a decider whose token carries the
	// declared claim value) and (b) record observed claims. Empty for
	// non-JWT principals (API keys, service accounts) and when authentication
	// is disabled (synthetic admin).
	Claims map[string][]string `json:"claims,omitempty"`
}

// HasRole reports whether the user carries the named role.
func (u User) HasRole(role string) bool {
	for _, r := range u.Roles {
		if r == role {
			return true
		}
	}
	return false
}

// userContextKey is the context key under which the authenticated user is
// stored by the middleware.
type userContextKey struct{}

// WithUser returns a context carrying user.
func WithUser(ctx context.Context, user User) context.Context {
	return context.WithValue(ctx, userContextKey{}, user)
}

// UserFromContext returns the authenticated user stored by the middleware,
// or the zero User when absent.
func UserFromContext(ctx context.Context) User {
	if user, ok := ctx.Value(userContextKey{}).(User); ok {
		return user
	}
	return User{}
}

// Middleware wraps next so that, when authentication is enabled, every
// request must carry a valid `Authorization: Bearer <token>` header that
// verifies against the identity provider (or an API-key credential, F-25).
// When neither OIDC nor API-key authentication is active it passes requests
// through unchanged.
func (a *Auth) Middleware(next http.Handler) http.Handler {
	return a.MiddlewareExempt(next)
}

// MiddlewareExempt is Middleware with a set of unauthenticated paths: requests
// whose path is in exempt bypass the token check (they are reachable without a
// Bearer token even when authentication is enabled). This is how the API keeps
// its sign-in entry points (e.g. /api/login and /api/register) reachable while
// still requiring a token on every other request. When neither OIDC nor
// API-key authentication is active it passes all requests through unchanged
// (they act as a synthetic admin).
//
// An exempt entry may contain `*` segments (matched against one path segment
// each, e.g. "/api/agents/*/credentials/*/renew") for routes whose authority
// is the presented credential itself rather than a human token — the agent
// self-service renew endpoint judges its own Bearer token in the handler.
//
// API-key authentication (F-25) is independent of OIDC: a bearer credential of
// the form `<username>:cdrom-…` is verified against the key directory even
// when OIDC is disabled, so API keys work in a local run that has no identity
// provider. When OIDC is disabled, a request that is not an API-key credential
// passes through unchanged (synthetic admin).
func (a *Auth) MiddlewareExempt(next http.Handler, exempt ...string) http.Handler {
	if !a.Enabled() && !a.APIKeyEnabled() && !a.ServiceAccountEnabled() {
		return next
	}
	exact := make(map[string]bool, len(exempt))
	var patterns []string
	for _, p := range exempt {
		if strings.Contains(p, "*") {
			patterns = append(patterns, p)
		} else {
			exact[p] = true
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if exact[r.URL.Path] || pathMatchesAny(patterns, r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		// Service-account credential (F-26): a bearer value of the form
		// `<login-name>:cdrom-sa-…` is verified against the service-account
		// directory instead of being treated as a JWT or an API key. It is
		// checked before the API-key branch because a service-account key
		// (`cdrom-sa-…`) also starts with the API-key prefix (`cdrom-`).
		if a.ServiceAccountEnabled() {
			if loginName, apiKey, ok := parseServiceAccountBearer(r); ok {
				user, err := a.serviceAccounts.Verify(r.Context(), loginName, apiKey)
				if err != nil {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error":"authentication required"}`))
					return
				}
				// Machine principals are OUTSIDE the admission gate (F-28.4
				// S3): the gate adjudicates HUMAN user principals only.
				next.ServeHTTP(w, r.WithContext(WithUser(r.Context(), user)))
				return
			}
		}
		// API-key credential (F-25): a bearer value of the form
		// `<username>:cdrom-…` is verified against the key directory instead
		// of being treated as a JWT. It is accepted anywhere a JWT would be,
		// so the two credential types coexist.
		if a.APIKeyEnabled() {
			if username, apiKey, ok := parseAPIKeyBearer(r); ok {
				user, err := a.apiKeys.Verify(r.Context(), username, apiKey)
				if err != nil {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error":"authentication required"}`))
					return
				}
				// Human principal via API key: GATED (F-28.4 S3) — the gate
				// correlates on the OWNER'S username (the key's owner).
				if !a.passAdmission(w, r, user) {
					return
				}
				next.ServeHTTP(w, r.WithContext(WithUser(r.Context(), user)))
				return
			}
		}
		// OIDC is disabled: a request that is not a service-account or
		// API-key credential passes through unchanged (it acts as a synthetic
		// admin).
		if !a.Enabled() {
			next.ServeHTTP(w, r)
			return
		}
		user, err := a.UserFromRequest(r)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"authentication required"}`))
			return
		}
		// Human principal via OIDC token: GATED (F-28.4 S3) — the admission
		// policy adjudicates the verified principal PER REQUEST (no cache).
		if !a.passAdmission(w, r, user) {
			return
		}
		next.ServeHTTP(w, r.WithContext(WithUser(r.Context(), user)))
	})
}

// pathMatchesAny reports whether path matches any of the exempt patterns:
// a `*` segment matches exactly one path segment, every other segment must
// match literally, and the segment counts must agree.
func pathMatchesAny(patterns []string, path string) bool {
	pathSegs := strings.Split(strings.Trim(path, "/"), "/")
	for _, pattern := range patterns {
		patSegs := strings.Split(strings.Trim(pattern, "/"), "/")
		if len(patSegs) != len(pathSegs) {
			continue
		}
		match := true
		for i, seg := range patSegs {
			if seg == "*" {
				if pathSegs[i] == "" {
					match = false
					break
				}
			} else if seg != pathSegs[i] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// UserFromRequest extracts the OAuth token from the request's
// `Authorization: Bearer <token>` header and verifies it against EACH
// configured provider in turn; the first provider that validates the token
// (signature, issuer, audience, expiry) wins, and its claim mapping shapes
// the returned user. It returns an error when the header is missing or
// malformed, or no provider accepts the token.
func (a *Auth) UserFromRequest(r *http.Request) (User, error) {
	if _, ok := bearerToken(r); !ok {
		return User{}, fmt.Errorf("auth: missing or malformed Authorization header")
	}
	var lastErr error
	for _, p := range a.Providers {
		user, err := p.UserFromRequest(r)
		if err == nil {
			return user, nil
		}
		lastErr = err
	}
	if lastErr != nil {
		return User{}, lastErr
	}
	return User{}, fmt.Errorf("auth: no OIDC providers configured")
}

// apiKeyPrefix is the shape marker of an API key: a bearer value of the form
// `<username>:cdrom-…` is an API-key credential (F-25); anything else is a
// JWT.
const apiKeyPrefix = "cdrom-"

// parseAPIKeyBearer reports whether the request's Authorization header carries
// an API-key credential (a bearer value of the form `<username>:cdrom-…`), and
// if so returns the username (the owner's email) and the key's plaintext. It
// reports false when the header is absent, is not a Bearer token, or the bearer
// value is not of the API-key shape (no colon, or the part after the colon does
// not start with the key prefix).
func parseAPIKeyBearer(r *http.Request) (username, apiKey string, ok bool) {
	token, ok := bearerToken(r)
	if !ok {
		return "", "", false
	}
	idx := strings.IndexByte(token, ':')
	if idx <= 0 {
		return "", "", false
	}
	username = token[:idx]
	apiKey = token[idx+1:]
	if !strings.HasPrefix(apiKey, apiKeyPrefix) {
		return "", "", false
	}
	return username, apiKey, true
}

// serviceAccountKeyPrefix is the shape marker of a service-account key (F-26):
// a bearer value of the form `<login-name>:cdrom-sa-…` is a service-account
// credential. It is a distinct, longer prefix than the API-key prefix
// (`cdrom-`), so the two credential types are told apart by the key's prefix.
const serviceAccountKeyPrefix = "cdrom-sa-"

// parseServiceAccountBearer reports whether the request's Authorization header
// carries a service-account credential (a bearer value of the form
// `<login-name>:cdrom-sa-…`), and if so returns the login name and the key's
// plaintext. It reports false when the header is absent, is not a Bearer
// token, or the bearer value is not of the service-account shape (no colon, or
// the part after the colon does not start with the service-account key
// prefix).
func parseServiceAccountBearer(r *http.Request) (loginName, apiKey string, ok bool) {
	token, ok := bearerToken(r)
	if !ok {
		return "", "", false
	}
	idx := strings.IndexByte(token, ':')
	if idx <= 0 {
		return "", "", false
	}
	loginName = token[:idx]
	apiKey = token[idx+1:]
	if !strings.HasPrefix(apiKey, serviceAccountKeyPrefix) {
		return "", "", false
	}
	return loginName, apiKey, true
}

// userFromIDToken extracts the principal from validated OIDC claims, applying
// the configured JWT claim mapping (F-14) to derive additional roles from a
// configurable claim (e.g. an enterprise IdP's group claim). The standard
// roles claim (stamped by the built-in IdP) is always read; the configured
// claim mapping is additive, so a principal can have token-stamped and
// claim-mapped roles at once.
func userFromIDToken(idToken *oidc.IDToken, cfg config.OIDCProviderConfig) User {
	var claims struct {
		Subject string   `json:"sub"`
		UserID  string   `json:"user_id"`
		Name    string   `json:"name"`
		Email   string   `json:"email"`
		Roles   []string `json:"roles"`
	}
	_ = idToken.Claims(&claims)
	// The principal's subject is read from the CONFIGURED subject claim
	// (F-28.4 Slice 3; default `sub`): the built-in IdP stamps `sub` with the
	// user's username, so the admission gate and the approver-set matching
	// correlate on it. A corporate IdP may stamp its subject elsewhere
	// (e.g. `preferred_username`) — the option accommodates that. The
	// numeric ID (the `user_id` claim) keys owner-scoped lookups.
	subject := claims.Subject
	if cfg.SubjectClaim != "" && cfg.SubjectClaim != "sub" {
		values := claimValues(idToken, cfg.SubjectClaim)
		if len(values) > 0 {
			subject = values[0]
		}
	}
	user := User{Subject: subject, Username: subject, UserID: claims.UserID, Name: claims.Name, Email: claims.Email, Roles: claims.Roles}
	// Capture the token's VERBATIM claims (F-27): a claim name → its value(s).
	// The API honors approval groups whose membership is derived from a claim
	// (a group's claim derivation matches a decider whose token carries the
	// declared claim value) and records observed claims. Scalars collapse to a
	// one-element slice; non-string/non-list values are skipped.
	var raw map[string]any
	_ = idToken.Claims(&raw)
	if raw != nil {
		user.Claims = make(map[string][]string, len(raw))
		for name, val := range raw {
			switch v := val.(type) {
			case string:
				user.Claims[name] = []string{v}
			case []any:
				items := make([]string, 0, len(v))
				for _, item := range v {
					if str, ok := item.(string); ok {
						items = append(items, str)
					}
				}
				if len(items) > 0 {
					user.Claims[name] = items
				}
			}
		}
	}
	// JWT claim mapping (F-14): read the configured claim and map its values
	// to role names, so group membership in an enterprise IdP drives Cdrom
	// roles without Cdrom's user directory knowing the user at all. When the
	// role claim is unset, claim mapping is disabled.
	if cfg.Roles.RoleClaim != "" {
		for _, value := range claimValues(idToken, cfg.Roles.RoleClaim) {
			if role := mappedRole(cfg.Roles, value); role != "" {
				user.Roles = appendRole(user.Roles, role)
			}
		}
	}
	return user
}

// mappedRole returns the role name a claim value maps to under the configured
// mapping: the explicit RoleMappings entry when present, otherwise the value
// itself as a role name when RoleClaimAsNames is set, otherwise "" (ignored).
func mappedRole(roles config.RolesConfig, value string) string {
	if role, ok := roles.RoleMappings[value]; ok {
		return role
	}
	if roles.RoleClaimAsNames {
		return value
	}
	return ""
}

// claimValues returns the values of a token claim, handling both a scalar
// string claim and a list-of-strings claim (e.g. an enterprise IdP's "groups"
// claim). A missing or non-string claim yields no values.
func claimValues(idToken *oidc.IDToken, name string) []string {
	var raw map[string]any
	_ = idToken.Claims(&raw)
	if raw == nil {
		return nil
	}
	switch v := raw[name].(type) {
	case string:
		return []string{v}
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

// appendRole appends role to roles if it is not already present.
func appendRole(roles []string, role string) []string {
	for _, r := range roles {
		if r == role {
			return roles
		}
	}
	return append(roles, role)
}

// DiscoveryDocument is the OIDC discovery document the API serves at
// /api/auth/oidc. It points a client at one identity provider's endpoints
// (discovered from the configured issuer) plus the API's own client_id and
// redirect_uri, so the client can run the authorization-code + PKCE flow
// against the IdP and then present the resulting token to the API. Name
// identifies which configured provider the document describes.
type DiscoveryDocument struct {
	Name                  string   `json:"name,omitempty"`
	Issuer                string   `json:"issuer"`
	AuthorizationEndpoint string   `json:"authorization_endpoint"`
	TokenEndpoint         string   `json:"token_endpoint"`
	JwksURI               string   `json:"jwks_uri"`
	ClientID              string   `json:"client_id"`
	RedirectURI           string   `json:"redirect_uri"`
	Scopes                []string `json:"scopes"`
	ResponseType          string   `json:"response_type"`
	CodeChallengeMethod   string   `json:"code_challenge_method"`
	// Presentation metadata for the sign-in page (config.ui): the display
	// label (falls back to Name), the explanatory line, the icon reference
	// (URL or Primer Octicon name), and the visibility/auto-login flags.
	// Always emitted so a login page can render every provider uniformly.
	DisplayName string `json:"display_name"`
	Description string `json:"description,omitempty"`
	Icon        string `json:"icon,omitempty"`
	ShowInUI    bool   `json:"show_in_ui"`
	AutoLogin   bool   `json:"auto_login,omitempty"`
}

// DiscoveryDocument returns the OIDC discovery document for this provider.
// It is nil when the provider is not active.
func (p *Provider) DiscoveryDocument() *DiscoveryDocument {
	if p == nil || !p.Enabled() {
		return nil
	}
	endpoint := p.oidcProvider.Endpoint()
	// The JWKS URL is not exposed by oauth2.Endpoint; read it from the
	// discovery document via the provider's Claims.
	var metadata struct {
		JwksURI string `json:"jwks_uri"`
	}
	_ = p.oidcProvider.Claims(&metadata)
	return &DiscoveryDocument{
		Name:                  p.cfg.Name,
		Issuer:                p.cfg.Issuer,
		AuthorizationEndpoint: endpoint.AuthURL,
		TokenEndpoint:         endpoint.TokenURL,
		JwksURI:               metadata.JwksURI,
		ClientID:              p.cfg.ClientID,
		RedirectURI:           p.cfg.RedirectURL,
		Scopes:                p.cfg.EffectiveScopes(),
		ResponseType:          "code",
		CodeChallengeMethod:   "S256",
		DisplayName:           p.cfg.EffectiveDisplayName(),
		Description:           p.cfg.UI.Description,
		Icon:                  p.cfg.UI.Icon,
		ShowInUI:              p.cfg.UI.EffectiveShowInUI(),
		AutoLogin:             p.cfg.UI.AutoLogin,
	}
}

// DiscoveryDocuments returns one discovery document per configured provider,
// in config order. It is nil when authentication is disabled.
func (a *Auth) DiscoveryDocuments() []*DiscoveryDocument {
	if !a.Enabled() {
		return nil
	}
	docs := make([]*DiscoveryDocument, 0, len(a.Providers))
	for _, p := range a.Providers {
		if doc := p.DiscoveryDocument(); doc != nil {
			docs = append(docs, doc)
		}
	}
	return docs
}

// ServeExchange exchanges an authorization code for a token set
// (POST /api/auth/exchange). The UI posts {provider, code, code_verifier};
// the provider is selected by name (defaulting to the built-in IdP), the
// code is exchanged at the provider's token endpoint with PKCE, and the
// validated token set is returned as JSON. Registered on the parent mux
// (outside the auth middleware) so the UI can call it before it holds a
// token.
func (a *Auth) ServeExchange(w http.ResponseWriter, r *http.Request) {
	if !a.Enabled() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"authentication is disabled"}`))
		return
	}
	var req struct {
		Provider     string `json:"provider"`
		Code         string `json:"code"`
		CodeVerifier string `json:"code_verifier"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid request body"}`))
		return
	}
	if req.Code == "" || req.CodeVerifier == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"code and code_verifier are required"}`))
		return
	}
	var provider *Provider
	if req.Provider != "" {
		provider = a.ProviderByName(req.Provider)
		if provider == nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"unknown OIDC provider"}`))
			return
		}
	} else {
		provider = a.IdPProvider()
		if provider == nil && len(a.Providers) > 0 {
			provider = a.Providers[0]
		}
	}
	set, err := provider.ExchangeCallback(r.Context(), req.Code, req.CodeVerifier)
	if err != nil {
		a.log().Info("auth: token exchange failed", "provider", provider.Name(), "err", err)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "token exchange failed: " + err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(set)
}

// ServeRefresh trades a refresh token for a fresh token set
// (POST /api/auth/refresh). The UI posts {provider, refresh_token}; the
// provider is selected by name (defaulting to the built-in IdP). Registered
// on the parent mux (outside the auth middleware) so the UI can call it
// before it holds a live token.
func (a *Auth) ServeRefresh(w http.ResponseWriter, r *http.Request) {
	if !a.Enabled() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"authentication is disabled"}`))
		return
	}
	var req struct {
		Provider     string `json:"provider"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid request body"}`))
		return
	}
	if req.RefreshToken == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"refresh_token is required"}`))
		return
	}
	var provider *Provider
	if req.Provider != "" {
		provider = a.ProviderByName(req.Provider)
		if provider == nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"unknown OIDC provider"}`))
			return
		}
	} else {
		provider = a.IdPProvider()
		if provider == nil && len(a.Providers) > 0 {
			provider = a.Providers[0]
		}
	}
	set, err := provider.Refresh(r.Context(), req.RefreshToken)
	if err != nil {
		a.log().Info("auth: token refresh failed", "provider", provider.Name(), "err", err)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "token refresh failed: " + err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(set)
}

// ServeDiscovery writes the OIDC discovery document to w (or a 404 when
// authentication is disabled). Without a query parameter it describes the
// built-in IdP provider; ?name=<provider> selects a specific provider by
// name (an unknown name is a 404). ?list=1 instead returns the discovery
// documents of ALL configured providers as a JSON array, so a client can
// offer a choice of sign-in providers.
func (a *Auth) ServeDiscovery(w http.ResponseWriter, r *http.Request) {
	if !a.Enabled() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"authentication is disabled"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Query().Has("list") {
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(a.DiscoveryDocuments())
		return
	}
	var provider *Provider
	if name := r.URL.Query().Get("name"); name != "" {
		provider = a.ProviderByName(name)
		if provider == nil {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"unknown OIDC provider"}`))
			return
		}
	} else {
		provider = a.IdPProvider()
		if provider == nil && len(a.Providers) > 0 {
			provider = a.Providers[0]
		}
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(provider.DiscoveryDocument())
}
