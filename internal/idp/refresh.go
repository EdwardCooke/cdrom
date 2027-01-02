package idp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	idppb "cdrom/internal/gen/cdrom/idp/v1"
)

// Refresh tokens are signed JWTs carrying the user's identity (sub =
// username, user_id, aud, iss) plus a unique jti. They are stateless —
// no store to consult — so a refresh is cheap and replica-agnostic; the
// Refresh RPC re-reads the user directory, so role/state changes bite
// immediately. Rotation: every refresh mints a fresh token and the
// presented one is spent (its jti is not tracked, so a replayed old
// token still works until its exp — acceptable for a UI session token).

// mintRefreshToken signs a refresh token for the user (sub = username).
func (s *GRPCServer) mintRefreshToken(user *User, audience, issuer string) (string, error) {
	jti, err := randomHex(16)
	if err != nil {
		return "", err
	}
	claims := map[string]any{
		"iss":     issuer,
		"sub":     user.Username,
		"user_id": strconv.FormatInt(user.ID, 10),
		"aud":     audience,
		"typ":     "refresh",
		"jti":     jti,
		"exp":     time.Now().Add(s.cfg.EffectiveRefreshTokenLifetime()).Unix(),
		"iat":     time.Now().Unix(),
	}
	return s.km.Sign(claims)
}

// mintUserToken signs a fresh access token for the user (the same claims
// Login stamps). Shared by Login and Refresh.
func (s *GRPCServer) mintUserToken(user *User, audience, issuer string) (string, error) {
	now := time.Now()
	claims := map[string]any{
		"iss": issuer,
		// The token's SUBJECT is the user's USERNAME (F-28.4): the admission
		// gate and the approver-set matching correlate on it. The numeric ID
		// travels as a convenience claim.
		"sub":     user.Username,
		"user_id": strconv.FormatInt(user.ID, 10),
		"aud":     audience,
		"exp":     now.Add(s.cfg.TokenLifetime).Unix(),
		"iat":     now.Unix(),
		"name":    userName(user),
		"email":   user.Email,
	}
	if len(user.Roles) > 0 {
		claims["roles"] = user.Roles
	}
	return s.km.Sign(claims)
}

// Refresh trades a refresh token for a fresh access token (+ a rotated
// refresh token). The user is re-read from the directory, so a deactivated
// or deprovisioned user stops refreshing immediately.
func (s *GRPCServer) Refresh(ctx context.Context, req *idppb.RefreshRequest) (*idppb.RefreshResponse, error) {
	if s.users == nil {
		return nil, status.Error(codes.Unimplemented, "user store is not configured")
	}
	if req.GetRefreshToken() == "" {
		return nil, status.Error(codes.Unauthenticated, "refresh token is required")
	}
	claims, err := s.km.Verify(req.GetRefreshToken())
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "invalid refresh token")
	}
	if claims["typ"] != "refresh" {
		return nil, status.Error(codes.Unauthenticated, "not a refresh token")
	}
	username, _ := claims["sub"].(string)
	if username == "" {
		return nil, status.Error(codes.Unauthenticated, "refresh token has no subject")
	}
	user, err := s.users.GetByUsername(ctx, username, false)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "user no longer exists")
	}
	if !user.Active {
		return nil, status.Error(codes.Unauthenticated, "account is deactivated")
	}
	audience := req.GetAudience()
	if audience == "" {
		if len(s.cfg.Audiences) > 0 {
			audience = s.cfg.Audiences[0]
		} else {
			audience = "cdrom-api"
		}
	}
	issuer := req.GetIssuer()
	if issuer == "" {
		issuer = s.cfg.EffectiveIssuer()
	}
	token, err := s.mintUserToken(user, audience, issuer)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "idp: sign user token: %v", err)
	}
	refresh, err := s.mintRefreshToken(user, audience, issuer)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "idp: sign refresh token: %v", err)
	}
	if s.metrics != nil {
		s.metrics.RecordTokenMinted("ui")
	}
	return &idppb.RefreshResponse{
		AccessToken:  token,
		TokenType:    "Bearer",
		ExpiresIn:    int64(s.cfg.TokenLifetime.Seconds()),
		IdToken:      token,
		RefreshToken: refresh,
	}, nil
}

// randomHex returns n random bytes as hex.
func randomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("idp: generate id: %w", err)
	}
	return hex.EncodeToString(b), nil
}
