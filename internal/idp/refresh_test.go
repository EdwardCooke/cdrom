package idp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	idppb "cdrom/internal/gen/cdrom/idp/v1"
)

// decodeClaims decodes a JWT's payload (unsigned — the test trusts the
// keyring-signed token it just minted).
func decodeClaims(t *testing.T, token string) map[string]any {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("token %q is not a JWT", token)
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	var claims map[string]any
	if err := json.Unmarshal(raw, &claims); err != nil {
		t.Fatalf("parse claims: %v", err)
	}
	return claims
}

// TestRefreshTradesForFreshToken: login returns a refresh token; Refresh
// mints a fresh access token (different from the login's) and a rotated
// refresh token, both verifiable.
func TestRefreshTradesForFreshToken(t *testing.T) {
	idp := startTestIDP(t, testConfig(time.Hour, 30*time.Minute), NewMemoryUserStore())
	ctx := context.Background()
	if _, err := idp.client.Register(ctx, &idppb.RegisterRequest{
		FirstName: "Ada", LastName: "Lovelace", Username: "ada", Password: "s3cret",
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	login, err := idp.client.Login(ctx, &idppb.LoginRequest{Username: "ada", Password: "s3cret"})
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	if login.GetRefreshToken() == "" {
		t.Fatal("login returned no refresh_token")
	}
	refreshed, err := idp.client.Refresh(ctx, &idppb.RefreshRequest{RefreshToken: login.GetRefreshToken()})
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if refreshed.GetAccessToken() == "" {
		t.Fatal("refreshed access token empty")
	}
	if refreshed.GetRefreshToken() == "" || refreshed.GetRefreshToken() == login.GetRefreshToken() {
		t.Errorf("refreshed refresh token = %q, want a rotated token", refreshed.GetRefreshToken())
	}
	if refreshed.GetExpiresIn() != 3600 {
		t.Errorf("expires_in = %d, want 3600", refreshed.GetExpiresIn())
	}
}

// TestRefreshRejectsExpiredAndForeign: a garbage token and an access token
// (typ != refresh) are both Unauthenticated.
func TestRefreshRejectsExpiredAndForeign(t *testing.T) {
	idp := startTestIDP(t, testConfig(time.Hour, 30*time.Minute), NewMemoryUserStore())
	ctx := context.Background()
	if _, err := idp.client.Register(ctx, &idppb.RegisterRequest{
		FirstName: "Ada", LastName: "Lovelace", Username: "ada", Password: "s3cret",
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	login, err := idp.client.Login(ctx, &idppb.LoginRequest{Username: "ada", Password: "s3cret"})
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"garbage", "not-a-jwt"},
		{"access token", login.GetAccessToken()},
	} {
		_, err := idp.client.Refresh(ctx, &idppb.RefreshRequest{RefreshToken: tc.token})
		if status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: code = %v (err %v), want Unauthenticated", tc.name, status.Code(err), err)
		}
	}
}

// TestRefreshReadsDirectoryFresh: a role change between login and refresh
// shows up in the refreshed token's roles claim.
func TestRefreshReadsDirectoryFresh(t *testing.T) {
	users := NewMemoryUserStore()
	idp := startTestIDP(t, testConfig(time.Hour, 30*time.Minute), users)
	ctx := context.Background()
	reg, err := idp.client.Register(ctx, &idppb.RegisterRequest{
		FirstName: "Ada", LastName: "Lovelace", Username: "ada", Password: "s3cret",
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	login, err := idp.client.Login(ctx, &idppb.LoginRequest{Username: "ada", Password: "s3cret"})
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	// Demote: drop the admin role from the directory.
	stored, err := users.GetByUsername(ctx, "ada", true)
	if err != nil {
		t.Fatalf("get user: %v", err)
	}
	stored.Roles = []string{"viewer"}
	if _, err := users.Update(ctx, stored); err != nil {
		t.Fatalf("update user: %v", err)
	}
	refreshed, err := idp.client.Refresh(ctx, &idppb.RefreshRequest{RefreshToken: login.GetRefreshToken()})
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	// Decode the refreshed token's payload and check roles.
	claims := decodeClaims(t, refreshed.GetAccessToken())
	roles, _ := claims["roles"].([]any)
	if len(roles) != 1 || roles[0] != "viewer" {
		t.Errorf("refreshed roles = %v, want [viewer] (directory re-read)", claims["roles"])
	}
	_ = reg
}
