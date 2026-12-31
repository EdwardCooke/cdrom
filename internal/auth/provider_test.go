package auth

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"cdrom/internal/config"
)

// --- fake OIDC identity provider for tests ---

// fakeIDP is a minimal in-process OIDC provider: it serves the discovery
// document, a JWKS with a freshly generated RSA key, and a token endpoint that
// mints a signed ID token. It lets the token-verification path be exercised
// end to end without a real identity provider.
type fakeIDP struct {
	server *httptest.Server
	issuer string
	key    *rsa.PrivateKey
	kid    string
	// lastSecret is the client_secret the last authorization_code token
	// request carried ("" when none was sent).
	lastSecret string
	// azureShape makes the token endpoint return an Azure-shaped pair: a
	// v1.0 access token (Graph audience, no roles) and a v2.0 id_token
	// (client audience, roles claim).
	azureShape bool
}

func newFakeIDP(t *testing.T) *fakeIDP {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	kid := "test-key"
	idp := &fakeIDP{key: key, kid: kid}

	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer":                                idp.issuer,
			"authorization_endpoint":                idp.issuer + "/auth",
			"token_endpoint":                        idp.issuer + "/token",
			"jwks_uri":                              idp.issuer + "/jwks",
			"id_token_signing_alg_values_supported": []string{"RS256"},
		})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(jwksJSON(&key.PublicKey, kid)))
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.FormValue("grant_type") == "authorization_code" && r.FormValue("client_secret") != "" {
			idp.lastSecret = r.FormValue("client_secret")
		}
		if r.FormValue("grant_type") == "refresh_token" {
			claims := map[string]any{
				"iss":       idp.issuer,
				"sub":       "test-user",
				"aud":       r.FormValue("client_id"),
				"exp":       time.Now().Add(time.Hour).Unix(),
				"iat":       time.Now().Unix(),
				"name":      "Test User",
				"email":     "test@example.com",
				"refreshed": true,
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  signJWT(t, key, kid, claims),
				"id_token":      signJWT(t, key, kid, claims),
				"token_type":    "Bearer",
				"expires_in":    3600,
				"refresh_token": "rt-rotated",
			})
			return
		}
		if idp.azureShape {
			accessClaims := map[string]any{
				"iss":   idp.issuer,
				"sub":   "test-user",
				"aud":   "00000003-0000-0000-c000-000000000000",
				"exp":   time.Now().Add(time.Hour).Unix(),
				"iat":   time.Now().Unix(),
				"typ":   "Bearer",
				"name":  "Test User",
				"email": "test@example.com",
			}
			idClaims := map[string]any{
				"iss":   idp.issuer,
				"sub":   "test-user",
				"aud":   r.FormValue("client_id"),
				"exp":   time.Now().Add(time.Hour).Unix(),
				"iat":   time.Now().Unix(),
				"name":  "Test User",
				"email": "test@example.com",
				"roles": []string{"operators"},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": signJWT(t, key, kid, accessClaims),
				"id_token":     signJWT(t, key, kid, idClaims),
				"token_type":   "Bearer",
			})
			return
		}
		claims := map[string]any{
			"iss":   idp.issuer,
			"sub":   "test-user",
			"aud":   r.FormValue("client_id"),
			"exp":   time.Now().Add(time.Hour).Unix(),
			"iat":   time.Now().Unix(),
			"name":  "Test User",
			"email": "test@example.com",
		}
		w.Header().Set("Content-Type", "application/json")
		// A real JWT (with aud) so ExchangeCallback keeps it as the Bearer
		// token instead of preferring the id_token; a distinct typ keeps
		// the two signatures apart.
		accessClaims := map[string]any{
			"iss":   idp.issuer,
			"sub":   "test-user",
			"aud":   r.FormValue("client_id"),
			"exp":   time.Now().Add(time.Hour).Unix(),
			"iat":   time.Now().Unix(),
			"typ":   "Bearer",
			"name":  "Test User",
			"email": "test@example.com",
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": signJWT(t, key, kid, accessClaims),
			"id_token":     signJWT(t, key, kid, claims),
			"token_type":   "Bearer",
		})
	})

	idp.server = httptest.NewServer(mux)
	idp.issuer = idp.server.URL
	t.Cleanup(idp.server.Close)
	return idp
}

// signJWT builds a compact RS256 JWT signed with key.
func signJWT(t *testing.T, key *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	header, _ := json.Marshal(map[string]any{"alg": "RS256", "typ": "JWT", "kid": kid})
	payload, _ := json.Marshal(claims)
	signingInput := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	hashed := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, hashed[:])
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

// jwksJSON renders the RSA public key as a JWKS document.
func jwksJSON(pub *rsa.PublicKey, kid string) string {
	n := base64.RawURLEncoding.EncodeToString(pub.N.Bytes())
	e := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes())
	b, _ := json.Marshal(map[string]any{
		"keys": []map[string]any{{
			"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256", "n": n, "e": e,
		}},
	})
	return string(b)
}

// testAuthConfig returns a complete, enabled auth config whose built-in
// IdP provider points at idp.
func testAuthConfig(idp *fakeIDP) config.AuthConfig {
	return config.AuthConfig{
		Enabled: true,
		IdP: config.OIDCProviderConfig{
			Name:        "idp",
			Issuer:      idp.issuer,
			ClientID:    "test-client",
			RedirectURL: "http://localhost:8080/api/auth/callback",
		},
	}
}

// signTestToken signs a token with the fake IdP's key for the given subject,
// audience, and lifetime, so the middleware's verifier accepts it.
func signTestToken(t *testing.T, idp *fakeIDP, subject, audience string, lifetime time.Duration) string {
	t.Helper()
	claims := map[string]any{
		"iss":   idp.issuer,
		"sub":   subject,
		"aud":   audience,
		"exp":   time.Now().Add(lifetime).Unix(),
		"iat":   time.Now().Unix(),
		"name":  "Test User",
		"email": "test@example.com",
	}
	return signJWT(t, idp.key, idp.kid, claims)
}

func TestMiddlewareDisabledPassthrough(t *testing.T) {
	a := &Auth{}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	rec := httptest.NewRecorder()
	a.Middleware(next).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
	if rec.Body.String() != "ok" {
		t.Errorf("body = %q, want ok", rec.Body.String())
	}
}

// TestMiddlewareBearerToken verifies that a request carrying a valid
// `Authorization: Bearer <token>` (signed by the IdP for the configured
// client) is authenticated and the user is placed in the context.
func TestMiddlewareBearerToken(t *testing.T) {
	idp := newFakeIDP(t)
	a, err := New(context.Background(), testAuthConfig(idp))
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	if !a.Enabled() {
		t.Fatal("expected auth to be enabled")
	}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(UserFromContext(r.Context()).Subject))
	})
	h := a.Middleware(next)

	token := signTestToken(t, idp, "u1", "test-client", time.Hour)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	if rec.Body.String() != "u1" {
		t.Errorf("body = %q, want u1", rec.Body.String())
	}
}

// TestMiddlewareMissingHeader verifies that a request with no Authorization
// header is rejected with 401.
func TestMiddlewareMissingHeader(t *testing.T) {
	idp := newFakeIDP(t)
	a, err := New(context.Background(), testAuthConfig(idp))
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("should not reach"))
	})
	h := a.Middleware(next)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("no header: status = %d, want 401", rec.Code)
	}
}

// TestMiddlewareWrongAudience verifies that a token whose audience does not
// match the configured client_id is rejected (the verifier enforces aud).
func TestMiddlewareWrongAudience(t *testing.T) {
	idp := newFakeIDP(t)
	a, err := New(context.Background(), testAuthConfig(idp))
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("should not reach"))
	})
	h := a.Middleware(next)
	token := signTestToken(t, idp, "u1", "some-other-client", time.Hour)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("wrong audience: status = %d, want 401", rec.Code)
	}
}

// TestDiscoveryDocument verifies that the discovery document points a client
// at the IdP's endpoints plus the API's client_id and redirect_uri.
func TestDiscoveryDocument(t *testing.T) {
	idp := newFakeIDP(t)
	a, err := New(context.Background(), testAuthConfig(idp))
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	rec := httptest.NewRecorder()
	a.ServeDiscovery(rec, httptest.NewRequest(http.MethodGet, "/api/auth/oidc", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var doc DiscoveryDocument
	if err := json.NewDecoder(rec.Body).Decode(&doc); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if doc.Issuer != idp.issuer {
		t.Errorf("issuer = %q, want %q", doc.Issuer, idp.issuer)
	}
	if doc.ClientID != "test-client" {
		t.Errorf("client_id = %q, want test-client", doc.ClientID)
	}
	if doc.RedirectURI != "http://localhost:8080/api/auth/callback" {
		t.Errorf("redirect_uri = %q", doc.RedirectURI)
	}
	if doc.AuthorizationEndpoint == "" || doc.TokenEndpoint == "" || doc.JwksURI == "" {
		t.Errorf("endpoints incomplete: %+v", doc)
	}
	// Unbranded provider: display name falls back to the name, shown in UI.
	if doc.DisplayName != "idp" || !doc.ShowInUI || doc.AutoLogin || doc.Description != "" || doc.Icon != "" {
		t.Errorf("presentation = %+v, want default idp/shown", doc)
	}
}

// TestDiscoveryPresentation verifies the ui: metadata rides the discovery
// documents (display name, description, icon, visibility, auto-login).
func TestDiscoveryPresentation(t *testing.T) {
	idp := newFakeIDP(t)
	second := newFakeIDP(t)
	cfg := config.AuthConfig{
		Enabled: true,
		IdP: config.OIDCProviderConfig{
			Name: "idp", Issuer: idp.issuer, ClientID: "idp-client",
			RedirectURL: "http://localhost:8080/api/auth/callback",
			UI:          config.ProviderUIConfig{DisplayName: "Cdrom IdP", Description: "Local accounts.", Icon: "key", ShowInUI: boolPtr(true)},
		},
		Providers: []config.OIDCProviderConfig{
			{
				Name: "corp", Issuer: second.issuer, ClientID: "corp-client",
				RedirectURL: "http://localhost:8080/api/auth/callback",
				UI: config.ProviderUIConfig{
					DisplayName: "Corporate SSO", Description: "Use your @corp.example account.",
					Icon: "https://example.com/corp.png", AutoLogin: true,
				},
			},
		},
	}
	a, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	var all []DiscoveryDocument
	rec := httptest.NewRecorder()
	a.ServeDiscovery(rec, httptest.NewRequest(http.MethodGet, "/api/auth/oidc?list=1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if err := json.NewDecoder(rec.Body).Decode(&all); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("documents = %d, want 2", len(all))
	}
	if all[0].DisplayName != "Cdrom IdP" || all[0].Description != "Local accounts." ||
		all[0].Icon != "key" || !all[0].ShowInUI || all[0].AutoLogin {
		t.Errorf("idp presentation = %+v", all[0])
	}
	if all[1].DisplayName != "Corporate SSO" || all[1].Description != "Use your @corp.example account." ||
		all[1].Icon != "https://example.com/corp.png" || !all[1].ShowInUI || !all[1].AutoLogin {
		t.Errorf("corp presentation = %+v", all[1])
	}
}

func boolPtr(b bool) *bool { return &b }

// TestMultiProviderMiddleware verifies a token from ANY configured provider
// (built-in IdP or external) authenticates, and each provider's own claim
// mapping shapes the user.
func TestMultiProviderMiddleware(t *testing.T) {
	idp := newFakeIDP(t)
	second := newFakeIDP(t)
	cfg := config.AuthConfig{
		Enabled: true,
		IdP: config.OIDCProviderConfig{
			Name:        "idp",
			Issuer:      idp.issuer,
			ClientID:    "idp-client",
			RedirectURL: "http://localhost:8080/api/auth/callback",
			Roles:       config.RolesConfig{RoleClaim: "groups", RoleMappings: map[string]string{"ops": "operator"}},
		},
		Providers: []config.OIDCProviderConfig{
			{
				Name:        "second",
				Issuer:      second.issuer,
				ClientID:    "second-client",
				RedirectURL: "http://localhost:8080/api/auth/callback",
				Roles:       config.RolesConfig{RoleClaim: "teams", RoleMappings: map[string]string{"eng": "engineer"}},
			},
		},
	}
	a, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	if len(a.Providers) != 2 {
		t.Fatalf("Providers = %d, want 2", len(a.Providers))
	}
	var got User
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = UserFromContext(r.Context())
	})
	h := a.Middleware(next)

	serve := func(token string) int {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}

	// Second provider's token, with its own claim mapping.
	token := signTokenWithClaims(t, second, "second-user", "second-client", map[string]any{
		"teams": []string{"eng"},
	})
	if code := serve(token); code != http.StatusOK {
		t.Fatalf("second-provider token: status = %d, want 200", code)
	}
	if got.Subject != "second-user" || !got.HasRole("engineer") {
		t.Errorf("user = %+v, want second-user with engineer role", got)
	}

	// IdP provider's token still works.
	token = signTokenWithClaims(t, idp, "idp-user", "idp-client", map[string]any{
		"groups": []string{"ops"},
	})
	if code := serve(token); code != http.StatusOK {
		t.Fatalf("idp-provider token: status = %d, want 200", code)
	}
	if got.Subject != "idp-user" || !got.HasRole("operator") {
		t.Errorf("user = %+v, want idp-user with operator role", got)
	}

	// A token signed by neither provider is rejected.
	token = signTestToken(t, idp, "ghost", "second-client", time.Hour)
	if code := serve(token); code != http.StatusUnauthorized {
		t.Errorf("cross-provider token: status = %d, want 401", code)
	}
}

// TestDiscoveryMultipleProviders verifies the discovery endpoint: default =
// the built-in IdP provider, ?name= selects a provider, ?list=1 returns all
// documents.
func TestDiscoveryMultipleProviders(t *testing.T) {
	idp := newFakeIDP(t)
	second := newFakeIDP(t)
	cfg := config.AuthConfig{
		Enabled: true,
		IdP:     config.OIDCProviderConfig{Name: "idp", Issuer: idp.issuer, ClientID: "idp-client", RedirectURL: "http://localhost:8080/api/auth/callback"},
		Providers: []config.OIDCProviderConfig{
			{Name: "second", Issuer: second.issuer, ClientID: "second-client", RedirectURL: "http://localhost:8080/api/auth/callback"},
		},
	}
	a, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	decode := func(target any, path string) {
		t.Helper()
		rec := httptest.NewRecorder()
		a.ServeDiscovery(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status = %d, want 200 (%s)", path, rec.Code, rec.Body.String())
		}
		if err := json.NewDecoder(rec.Body).Decode(target); err != nil {
			t.Fatalf("%s: decode: %v", path, err)
		}
	}

	var def DiscoveryDocument
	decode(&def, "/api/auth/oidc")
	if def.Name != "idp" || def.Issuer != idp.issuer || def.ClientID != "idp-client" {
		t.Errorf("default discovery = %+v, want idp provider", def)
	}

	var selected DiscoveryDocument
	decode(&selected, "/api/auth/oidc?name=second")
	if selected.Name != "second" || selected.Issuer != second.issuer || selected.ClientID != "second-client" {
		t.Errorf("named discovery = %+v, want second", selected)
	}

	var all []DiscoveryDocument
	decode(&all, "/api/auth/oidc?list=1")
	if len(all) != 2 || all[0].Name != "idp" || all[1].Name != "second" {
		t.Errorf("listed discovery = %+v, want [idp second]", all)
	}

	rec := httptest.NewRecorder()
	a.ServeDiscovery(rec, httptest.NewRequest(http.MethodGet, "/api/auth/oidc?name=nope", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("unknown provider: status = %d, want 404", rec.Code)
	}
}

// TestExchangeCallback verifies the code exchange returns a token set
// (access token + validated id token) from the provider's token endpoint.
func TestExchangeCallback(t *testing.T) {
	idp := newFakeIDP(t)
	p, err := NewProvider(context.Background(), testAuthConfig(idp).IdP)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	set, err := p.ExchangeCallback(context.Background(), "some-code", "verifier-123")
	if err != nil {
		t.Fatalf("ExchangeCallback: %v", err)
	}
	if set.AccessToken == "" || set.AccessToken == set.IDToken {
		t.Errorf("AccessToken = %q, want the signed access token (distinct from the id token)", set.AccessToken)
	}
	if set.TokenType != "Bearer" {
		t.Errorf("TokenType = %q, want Bearer", set.TokenType)
	}
	if set.IDToken == "" {
		t.Error("IDToken empty, want a signed id token")
	}
}

// TestServeExchange verifies the POST /api/auth/exchange handler: it
// exchanges the code for the named provider and returns the token set, and
// rejects missing fields / unknown providers.
func TestServeExchange(t *testing.T) {
	idp := newFakeIDP(t)
	a, err := New(context.Background(), testAuthConfig(idp))
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	post := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		a.ServeExchange(rec, httptest.NewRequest(http.MethodPost, "/api/auth/exchange", strings.NewReader(body)))
		return rec
	}
	rec := post(`{"provider":"idp","code":"abc","code_verifier":"v"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var set TokenSet
	if err := json.NewDecoder(rec.Body).Decode(&set); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if set.AccessToken == "" || set.AccessToken == set.IDToken {
		t.Errorf("AccessToken = %q, want the signed access token (distinct from the id token)", set.AccessToken)
	}
	if rec := post(`{"code":"abc"}`); rec.Code != http.StatusBadRequest {
		t.Errorf("missing verifier: status = %d, want 400", rec.Code)
	}
	if rec := post(`{"provider":"nope","code":"abc","code_verifier":"v"}`); rec.Code != http.StatusNotFound {
		t.Errorf("unknown provider: status = %d, want 404", rec.Code)
	}
}

// TestServeRefresh verifies the POST /api/auth/refresh handler trades a
// refresh token for a fresh token set (and rejects a missing token).
func TestServeRefresh(t *testing.T) {
	idp := newFakeIDP(t)
	a, err := New(context.Background(), testAuthConfig(idp))
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	post := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		a.ServeRefresh(rec, httptest.NewRequest(http.MethodPost, "/api/auth/refresh", strings.NewReader(body)))
		return rec
	}
	rec := post(`{"provider":"idp","refresh_token":"rt-1"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var set TokenSet
	if err := json.NewDecoder(rec.Body).Decode(&set); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if set.AccessToken == "" || set.RefreshToken != "rt-rotated" {
		t.Errorf("set = %+v, want access token + rotated refresh token", set)
	}
	if rec := post(`{"provider":"idp"}`); rec.Code != http.StatusBadRequest {
		t.Errorf("missing token: status = %d, want 400", rec.Code)
	}
}

// TestExchangeSendsClientSecret verifies a configured client_secret rides
// on the token request (confidential clients, e.g. Azure Entra apps).
func TestExchangeSendsClientSecret(t *testing.T) {
	idp := newFakeIDP(t)
	cfg := testAuthConfig(idp)
	cfg.IdP.ClientSecret = "shh"
	p, err := NewProvider(context.Background(), cfg.IdP)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	if _, err := p.ExchangeCallback(context.Background(), "code", "verifier"); err != nil {
		t.Fatalf("ExchangeCallback: %v", err)
	}
	if idp.lastSecret != "shh" {
		t.Errorf("client_secret sent = %q, want shh", idp.lastSecret)
	}
}

// TestExchangePrefersIDTokenForAzureShape verifies an Azure-shaped token
// response (access token with a Graph audience, id_token with the app's
// roles) yields the id_token as the Bearer token, so the roles claim
// reaches the API.
func TestExchangePrefersIDTokenForAzureShape(t *testing.T) {
	idp := newFakeIDP(t)
	idp.azureShape = true
	cfg := testAuthConfig(idp)
	cfg.IdP.Roles = config.RolesConfig{
		RoleClaim:    "roles",
		RoleMappings: map[string]string{"operators": "operator"},
	}
	p, err := NewProvider(context.Background(), cfg.IdP)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	set, err := p.ExchangeCallback(context.Background(), "code", "verifier")
	if err != nil {
		t.Fatalf("ExchangeCallback: %v", err)
	}
	if set.AccessToken != set.IDToken {
		t.Errorf("AccessToken != IDToken, want the id_token as the Bearer token")
	}
	// And the Bearer token verifies and maps roles.
	req := httptest.NewRequest(http.MethodGet, "/api/pipelines", nil)
	req.Header.Set("Authorization", "Bearer "+set.AccessToken)
	user, err := p.UserFromRequest(req)
	if err != nil {
		t.Fatalf("UserFromRequest: %v", err)
	}
	if !slices.Contains(user.Roles, "operator") {
		t.Errorf("user roles = %v, want to include operator (mapped from the roles claim)", user.Roles)
	}
}

// TestBearerTokenQueryParam verifies the ?token= fallback the WebSocket
// handshake uses (headers are impossible there).
func TestBearerTokenQueryParam(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/api/ws?token=query-token", nil)
	if token, ok := bearerToken(req); !ok || token != "query-token" {
		t.Errorf("bearerToken(query) = %q/%v, want query-token/true", token, ok)
	}
	req.Header.Set("Authorization", "Bearer header-token")
	if token, _ := bearerToken(req); token != "header-token" {
		t.Errorf("bearerToken(header) = %q, want header-token (header wins)", token)
	}
}

func TestNewPKCEStateRoundTrip(t *testing.T) {
	state, verifier := NewPKCEState()
	if verifier == "" {
		t.Fatal("empty code verifier")
	}
	if got := CodeVerifierFromState(state); got != verifier {
		t.Errorf("CodeVerifierFromState(%q) = %q, want %q", state, got, verifier)
	}
}

func TestCodeVerifierFromStateMalformed(t *testing.T) {
	if got := CodeVerifierFromState("no-dot-here"); got != "" {
		t.Errorf("CodeVerifierFromState(malformed) = %q, want empty", got)
	}
}

func TestCodeChallenge(t *testing.T) {
	verifier := "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXb"
	sum := sha256.Sum256([]byte(verifier))
	want := base64.RawURLEncoding.EncodeToString(sum[:])
	if got := codeChallenge(verifier); got != want {
		t.Errorf("codeChallenge = %q, want %q", got, want)
	}
}

func TestAuthURL(t *testing.T) {
	idp := newFakeIDP(t)
	p, err := NewProvider(context.Background(), testAuthConfig(idp).IdP)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	state, verifier := NewPKCEState()
	u, err := url.Parse(p.AuthURL(state, verifier))
	if err != nil {
		t.Fatalf("parse auth url: %v", err)
	}
	q := u.Query()
	if q.Get("response_type") != "code" {
		t.Errorf("response_type = %q, want code", q.Get("response_type"))
	}
	if q.Get("client_id") != "test-client" {
		t.Errorf("client_id = %q, want test-client", q.Get("client_id"))
	}
	if q.Get("state") != state {
		t.Errorf("state = %q, want %q", q.Get("state"), state)
	}
	if q.Get("code_challenge_method") != "S256" {
		t.Errorf("code_challenge_method = %q", q.Get("code_challenge_method"))
	}
	if q.Get("code_challenge") != codeChallenge(verifier) {
		t.Error("code_challenge does not match the verifier")
	}
	if q.Get("redirect_uri") != "http://localhost:8080/api/auth/callback" {
		t.Errorf("redirect_uri = %q", q.Get("redirect_uri"))
	}
}
