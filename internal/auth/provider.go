package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	oidc "github.com/coreos/go-oidc/v3/oidc"

	"cdrom/internal/config"
)

// Provider wraps ONE OIDC identity provider: it performs discovery, builds
// the authorization redirect (with PKCE), exchanges the callback code for a
// validated ID token, and verifies the OAuth token a client presents to the
// API. An Auth bundle holds one Provider per configured provider
// (config.AuthConfig.Providers) and accepts a token from any of them.
type Provider struct {
	oidcProvider *oidc.Provider
	verifier     *oidc.IDTokenVerifier
	cfg          config.OIDCProviderConfig
	httpClient   *http.Client
	// audiences are the audience values accepted on a presented token. When
	// empty the verifier's built-in client_id check is used (the token's aud
	// must contain the client_id); when set, the token's aud must contain one
	// of these.
	audiences []string
}

// NewProvider performs OIDC discovery against cfg.Issuer and returns a ready
// provider. It makes a network call to fetch the provider's metadata and
// signing keys. It uses the default HTTP client; use NewProviderWithClient to
// talk to an IdP that serves TLS.
func NewProvider(ctx context.Context, cfg config.OIDCProviderConfig) (*Provider, error) {
	return NewProviderWithClient(ctx, cfg, nil)
}

// NewProviderWithClient is NewProvider with an explicit HTTP client, used to
// reach an IdP that serves TLS (the client must trust the IdP's CA). A nil
// client falls back to the default.
func NewProviderWithClient(ctx context.Context, cfg config.OIDCProviderConfig, httpClient *http.Client) (*Provider, error) {
	if httpClient == nil {
		httpClient = http.DefaultClient
		httpClient.Timeout = 30 * time.Second
	}
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, httpClient), cfg.Issuer)
	if err != nil {
		return nil, fmt.Errorf("auth: oidc discovery %q: %w", cfg.Issuer, err)
	}
	// When a token audience is configured, the verifier skips the built-in
	// client_id check and the provider enforces the audience explicitly (see
	// UserFromRequest); otherwise the verifier checks the token's aud against
	// the client_id.
	verifierCfg := &oidc.Config{ClientID: cfg.ClientID}
	if cfg.TokenAudience != "" {
		verifierCfg.SkipClientIDCheck = true
	}
	verifier := provider.Verifier(verifierCfg)
	return &Provider{
		oidcProvider: provider,
		verifier:     verifier,
		cfg:          cfg,
		httpClient:   httpClient,
		audiences:    audiencesFromConfig(cfg),
	}, nil
}

// Name returns the provider's configured name (unique within the auth
// config's provider list).
func (p *Provider) Name() string {
	if p == nil {
		return ""
	}
	return p.cfg.Name
}

// audiencesFromConfig returns the audience values accepted on a presented
// token: the configured TokenAudience when set, otherwise the client_id.
func audiencesFromConfig(cfg config.OIDCProviderConfig) []string {
	if cfg.TokenAudience != "" {
		return []string{cfg.TokenAudience}
	}
	if cfg.ClientID != "" {
		return []string{cfg.ClientID}
	}
	return nil
}

// Enabled reports whether the provider is active.
func (p *Provider) Enabled() bool {
	return p != nil && p.oidcProvider != nil
}

// UserFromRequest extracts the OAuth token from the request's
// `Authorization: Bearer <token>` header, verifies it against the identity
// provider (signature, issuer, audience, and expiry), and returns the
// authenticated user. It returns an error when the header is missing or
// malformed, or the token fails verification.
func (p *Provider) UserFromRequest(r *http.Request) (User, error) {
	token, ok := bearerToken(r)
	if !ok {
		return User{}, fmt.Errorf("auth: missing or malformed Authorization header")
	}
	idToken, err := p.verifier.Verify(r.Context(), token)
	if err != nil {
		return User{}, fmt.Errorf("auth: verify token: %w", err)
	}
	// When a token audience is configured the verifier skipped the client_id
	// check, so enforce the audience here.
	if p.cfg.TokenAudience != "" && !p.audienceOK(idToken.Audience) {
		return User{}, fmt.Errorf("auth: token audience %v not accepted", idToken.Audience)
	}
	user := userFromIDToken(idToken, p.cfg)
	// Diagnostic (CDROM_LOG_LEVEL=debug): the verbatim claims — the
	// cheapest way to see WHY a role mapping missed (e.g. Azure only
	// emits a roles claim when the user is assigned an app role).
	var raw map[string]any
	_ = idToken.Claims(&raw)
	slog.Debug("auth: verified token claims", "provider", p.cfg.Name, "claims", raw)
	return user, nil
}

// audienceOK reports whether the token's audience contains any of the
// provider's accepted audiences.
func (p *Provider) audienceOK(aud []string) bool {
	for _, want := range p.audiences {
		for _, got := range aud {
			if got == want {
				return true
			}
		}
	}
	return false
}

// bearerToken returns the token from the request's Authorization header. It
// reports false when the header is absent or is not a Bearer token. As a
// fallback it accepts a ?token= query parameter — WebSockets cannot set
// headers, so the UI passes its Bearer token that way on /api/ws.
func bearerToken(r *http.Request) (string, bool) {
	header := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(header) >= len(prefix) && strings.EqualFold(header[:len(prefix)], prefix) {
		if token := strings.TrimSpace(header[len(prefix):]); token != "" {
			return token, true
		}
	}
	if token := strings.TrimSpace(r.URL.Query().Get("token")); token != "" {
		return token, true
	}
	return "", false
}

// NewPKCEState generates a random state value and a matching PKCE code
// verifier, packing both into the state so the callback can recover the
// verifier without any server-side pre-auth store. The state format is
// "<random>.<codeVerifier>".
func NewPKCEState() (state, codeVerifier string) {
	random := randomToken(16)
	verifier := randomToken(32)
	return random + "." + verifier, verifier
}

// CodeVerifierFromState recovers the PKCE code verifier that was packed into
// state by NewPKCEState.
func CodeVerifierFromState(state string) string {
	parts := strings.SplitN(state, ".", 2)
	if len(parts) != 2 {
		return ""
	}
	return parts[1]
}

// AuthURL builds the identity provider's authorization endpoint URL for the
// authorization-code + PKCE flow. state is echoed back to the callback (and
// carries the PKCE verifier); codeVerifier is the matching S256 challenge
// input.
func (p *Provider) AuthURL(state, codeVerifier string) string {
	endpoint := p.oidcProvider.Endpoint()
	q := url.Values{}
	q.Set("response_type", "code")
	q.Set("client_id", p.cfg.ClientID)
	q.Set("redirect_uri", p.cfg.RedirectURL)
	q.Set("scope", strings.Join(p.cfg.EffectiveScopes(), " "))
	q.Set("state", state)
	q.Set("code_challenge", codeChallenge(codeVerifier))
	q.Set("code_challenge_method", "S256")
	return endpoint.AuthURL + "?" + q.Encode()
}

// TokenSet is the token response the UI keeps after exchanging an
// authorization code: the access token it presents as a Bearer token on
// every API request, plus the id token (validated) and the lifetime.
type TokenSet struct {
	AccessToken  string `json:"access_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int    `json:"expires_in,omitempty"`
	IDToken      string `json:"id_token,omitempty"`
	RefreshToken string `json:"refresh_token,omitempty"`
}

// ExchangeCallback exchanges the authorization code from the callback for a
// validated token set. codeVerifier is the PKCE verifier that matches the
// challenge sent in AuthURL. The id token is verified against the provider's
// JWKS (signature, issuer, audience, expiry) before it is returned, so a
// token set only comes back when the provider really issued it.
func (p *Provider) ExchangeCallback(ctx context.Context, code, codeVerifier string) (*TokenSet, error) {
	endpoint := p.oidcProvider.Endpoint()
	form := url.Values{}
	form.Set("grant_type", "authorization_code")
	form.Set("code", code)
	form.Set("redirect_uri", p.cfg.RedirectURL)
	form.Set("client_id", p.cfg.ClientID)
	if p.cfg.ClientSecret != "" {
		form.Set("client_secret", p.cfg.ClientSecret)
	}
	form.Set("code_verifier", codeVerifier)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("auth: build token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: token exchange: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("auth: token exchange: status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var tokenResp struct {
		AccessToken  string `json:"access_token"`
		TokenType    string `json:"token_type"`
		ExpiresIn    int    `json:"expires_in"`
		IDToken      string `json:"id_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tokenResp); err != nil {
		return nil, fmt.Errorf("auth: decode token response: %w", err)
	}
	if tokenResp.IDToken == "" {
		return nil, fmt.Errorf("auth: token response missing id_token")
	}
	if _, err := p.verifier.Verify(ctx, tokenResp.IDToken); err != nil {
		return nil, fmt.Errorf("auth: verify id token: %w", err)
	}
	set := &TokenSet{
		AccessToken:  tokenResp.AccessToken,
		TokenType:    tokenResp.TokenType,
		ExpiresIn:    tokenResp.ExpiresIn,
		IDToken:      tokenResp.IDToken,
		RefreshToken: tokenResp.RefreshToken,
	}
	if set.TokenType == "" {
		set.TokenType = "Bearer"
	}
	if set.AccessToken == "" || !p.tokenAudienceOK(set.AccessToken) {
		// Some providers return only an id token; it carries the same claims
		// and verifies identically, so it doubles as the Bearer token. Others
		// (Keycloak) mint an access token with NO aud claim — the verifier's
		// client_id check would reject it, so prefer the id_token (which
		// carries aud) as the Bearer token. Azure's access token is worse:
		// it is a v1.0 Graph token (aud = Graph, iss = sts.windows.net) with
		// no roles claim — the id_token is the v2.0 token carrying the app's
		// roles, so it must be the Bearer token there too.
		set.AccessToken = tokenResp.IDToken
	}
	return set, nil
}

// Refresh exchanges a refresh token for a fresh token set (the
// refresh_token grant). The id token is verified against the provider's
// JWKS before it is returned, mirroring ExchangeCallback.
func (p *Provider) Refresh(ctx context.Context, refreshToken string) (*TokenSet, error) {
	endpoint := p.oidcProvider.Endpoint()
	form := url.Values{}
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", refreshToken)
	form.Set("client_id", p.cfg.ClientID)
	if p.cfg.ClientSecret != "" {
		form.Set("client_secret", p.cfg.ClientSecret)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("auth: build refresh request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: refresh: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("auth: refresh: status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var tokenResp struct {
		AccessToken  string `json:"access_token"`
		TokenType    string `json:"token_type"`
		ExpiresIn    int    `json:"expires_in"`
		IDToken      string `json:"id_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tokenResp); err != nil {
		return nil, fmt.Errorf("auth: decode refresh response: %w", err)
	}
	if tokenResp.IDToken == "" {
		return nil, fmt.Errorf("auth: refresh response missing id_token")
	}
	if _, err := p.verifier.Verify(ctx, tokenResp.IDToken); err != nil {
		return nil, fmt.Errorf("auth: verify refreshed id token: %w", err)
	}
	set := &TokenSet{
		AccessToken:  tokenResp.AccessToken,
		TokenType:    tokenResp.TokenType,
		ExpiresIn:    tokenResp.ExpiresIn,
		IDToken:      tokenResp.IDToken,
		RefreshToken: tokenResp.RefreshToken,
	}
	if set.TokenType == "" {
		set.TokenType = "Bearer"
	}
	if set.AccessToken == "" || !p.tokenAudienceOK(set.AccessToken) {
		set.AccessToken = tokenResp.IDToken
	}
	// Some providers (Keycloak) do not rotate: keep the presented token
	// when the response carries no new one.
	if set.RefreshToken == "" {
		set.RefreshToken = refreshToken
	}
	return set, nil
}

// tokenAudienceOK reports whether a JWT's aud claim contains one of the
// provider's accepted audiences (the configured TokenAudience when set,
// else the client_id) — the same bar UserFromRequest enforces. An access
// token whose aud misses it (Azure's Graph token) cannot be the Bearer
// token, however well-formed it is.
func (p *Provider) tokenAudienceOK(jwt string) bool {
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	var claims struct {
		Audience any `json:"aud"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return false
	}
	var auds []string
	switch v := claims.Audience.(type) {
	case string:
		if v != "" {
			auds = []string{v}
		}
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				auds = append(auds, s)
			}
		}
	}
	for _, want := range p.audiences {
		for _, got := range auds {
			if got == want {
				return true
			}
		}
	}
	return false
}

// codeChallenge derives the S256 PKCE code challenge from a verifier.
func codeChallenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// randomToken returns a URL-safe random string of the given byte length.
func randomToken(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		// crypto/rand failure is fatal; return empty so the error surfaces
		// later rather than panicking.
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(buf)
}
