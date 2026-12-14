package hoglite

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
)

// AuthConfig configures database-level authentication on the API listener:
//   - "off" (default): disabled (rely on network isolation)
//   - "token": static shared bearer secret loaded from Token or TokenFile
type AuthConfig struct {
	Mode      string
	Token     string
	TokenFile string
}

// Auth authenticates API requests using a static shared bearer token.
type Auth struct {
	staticToken []byte
}

const maxTokenSize = 32 << 10

// NewAuth validates database authentication configuration at startup.
// Mode "off" (or empty) returns (nil, nil), disabling API authentication.
func NewAuth(cfg AuthConfig) (*Auth, error) {
	if cfg.Mode == "" || cfg.Mode == "off" {
		if cfg.Token != "" || cfg.TokenFile != "" {
			log.Print("warning: authentication is off despite partial token configuration")
		}
		return nil, nil
	}
	if cfg.Mode != "token" {
		return nil, errors.New("auth mode must be off or token")
	}
	if (cfg.Token == "") == (cfg.TokenFile == "") {
		return nil, errors.New("token auth mode requires exactly one of token or token file")
	}
	raw := cfg.Token
	if cfg.TokenFile != "" {
		b, err := os.ReadFile(cfg.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("read auth token file: %w", err)
		}
		raw = strings.TrimSpace(string(b))
	}
	if raw == "" || strings.ContainsAny(raw, " \t\r\n") || len(raw) > maxTokenSize {
		return nil, errors.New("auth token must be non-empty without whitespace")
	}
	return &Auth{staticToken: []byte(raw)}, nil
}

// NewJWTAuth is a compatibility alias for NewAuth.
func NewJWTAuth(_ context.Context, cfg AuthConfig) (*Auth, error) {
	return NewAuth(cfg)
}

func (s *Server) authorize(r *http.Request) (*http.Request, int) {
	if s.auth == nil {
		return r, 0
	}
	raw, ok := bearerToken(r)
	if !ok {
		return r, http.StatusUnauthorized
	}
	if len(raw) > maxTokenSize || subtle.ConstantTimeCompare([]byte(raw), s.auth.staticToken) != 1 {
		return r, http.StatusUnauthorized
	}
	return r, 0
}

func bearerToken(r *http.Request) (string, bool) {
	vals := r.Header.Values("Authorization")
	if len(vals) != 1 {
		return "", false
	}
	scheme, token, ok := strings.Cut(vals[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" || strings.ContainsAny(token, " \t\r\n") {
		return "", false
	}
	return token, true
}

func forwardAuthority(dst, src *http.Request) {
	if h := src.Header.Get("Authorization"); h != "" {
		dst.Header.Set("Authorization", h)
	}
}
