package auth

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"

	"printforge/orchestrator/internal/domain"
)

type Config struct {
	Mode      string
	TenantID  string
	Audience  string
	DevHMAC   string
}

type Validator struct {
	cfg  Config
	jwks keyfunc.Keyfunc
}

func New(ctx context.Context, cfg Config) (*Validator, error) {
	v := &Validator{cfg: cfg}
	if strings.EqualFold(cfg.Mode, "entra") {
		if cfg.TenantID == "" || cfg.Audience == "" {
			return nil, fmt.Errorf("ENTRA_TENANT_ID and ENTRA_AUDIENCE are required when AUTH_MODE=entra")
		}
		jwksURL := fmt.Sprintf("https://login.microsoftonline.com/%s/discovery/v2.0/keys", cfg.TenantID)
		jwks, err := keyfunc.NewDefaultCtx(ctx, []string{jwksURL})
		if err != nil {
			return nil, fmt.Errorf("entra jwks: %w", err)
		}
		v.jwks = jwks
	}
	if strings.EqualFold(cfg.Mode, "dev") && cfg.DevHMAC == "" {
		return nil, fmt.Errorf("AUTH_DEV_HMAC is required when AUTH_MODE=dev")
	}
	return v, nil
}

func (v *Validator) Validate(_ context.Context, token string) (domain.Principal, error) {
	if strings.EqualFold(v.cfg.Mode, "dev") {
		return v.validateHMAC(token)
	}
	return v.validateEntra(token)
}

func (v *Validator) validateEntra(token string) (domain.Principal, error) {
	parsed, err := jwt.Parse(token, v.jwks.Keyfunc, jwt.WithValidMethods([]string{"RS256"}))
	if err != nil || !parsed.Valid {
		return domain.Principal{}, fmt.Errorf("invalid entra token")
	}
	claims, ok := parsed.Claims.(jwt.MapClaims)
	if !ok {
		return domain.Principal{}, fmt.Errorf("invalid entra claims")
	}
	iss, _ := claims["iss"].(string)
	wantIss := fmt.Sprintf("https://login.microsoftonline.com/%s/v2.0", v.cfg.TenantID)
	if iss != wantIss {
		return domain.Principal{}, fmt.Errorf("unexpected issuer")
	}
	if !audienceMatches(claims["aud"], v.cfg.Audience) {
		return domain.Principal{}, fmt.Errorf("unexpected audience")
	}
	sub, _ := claims["oid"].(string)
	if sub == "" {
		sub, _ = claims["sub"].(string)
	}
	email, _ := claims["preferred_username"].(string)
	if email == "" {
		email, _ = claims["upn"].(string)
	}
	if sub == "" {
		return domain.Principal{}, fmt.Errorf("token missing subject")
	}
	return domain.Principal{Subject: sub, Email: email}, nil
}

func (v *Validator) validateHMAC(token string) (domain.Principal, error) {
	parsed, err := jwt.Parse(token, func(t *jwt.Token) (any, error) {
		if t.Method != jwt.SigningMethodHS256 {
			return nil, fmt.Errorf("unexpected signing method")
		}
		return []byte(v.cfg.DevHMAC), nil
	}, jwt.WithValidMethods([]string{"HS256"}))
	if err != nil || !parsed.Valid {
		return domain.Principal{}, fmt.Errorf("invalid token")
	}
	claims, ok := parsed.Claims.(jwt.MapClaims)
	if !ok {
		return domain.Principal{}, fmt.Errorf("invalid claims")
	}
	sub, _ := claims["sub"].(string)
	email, _ := claims["preferred_username"].(string)
	if sub == "" {
		return domain.Principal{}, fmt.Errorf("token missing subject")
	}
	return domain.Principal{Subject: sub, Email: email}, nil
}

func (v *Validator) MintDev(sub, email string, ttl time.Duration) (string, error) {
	if !strings.EqualFold(v.cfg.Mode, "dev") {
		return "", fmt.Errorf("dev token mint is disabled")
	}
	now := time.Now()
	claims := jwt.MapClaims{
		"sub":                sub,
		"oid":                sub,
		"preferred_username": email,
		"aud":                v.cfg.Audience,
		"iss":                "printforge-dev",
		"iat":                now.Unix(),
		"exp":                now.Add(ttl).Unix(),
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString([]byte(v.cfg.DevHMAC))
}

func audienceMatches(aud any, want string) bool {
	switch v := aud.(type) {
	case string:
		return v == want
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s == want {
				return true
			}
		}
	}
	return false
}
