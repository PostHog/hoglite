package hoglite

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestNewAuthConfigValidation(t *testing.T) {
	if a, err := NewAuth(AuthConfig{Mode: ""}); err != nil || a != nil {
		t.Fatalf("empty mode = (%v, %v), want (nil, nil)", a, err)
	}
	if a, err := NewAuth(AuthConfig{Mode: "off"}); err != nil || a != nil {
		t.Fatalf("off mode = (%v, %v), want (nil, nil)", a, err)
	}
	if _, err := NewAuth(AuthConfig{Mode: "enforce"}); err == nil {
		t.Fatal("unsupported mode enforce succeeded")
	}
	if _, err := NewAuth(AuthConfig{Mode: "token"}); err == nil {
		t.Fatal("token mode without token succeeded")
	}
	if _, err := NewAuth(AuthConfig{Mode: "token", Token: "a", TokenFile: "/tmp/x"}); err == nil {
		t.Fatal("token mode with both token and token file succeeded")
	}
	if _, err := NewAuth(AuthConfig{Mode: "token", Token: "has space"}); err == nil {
		t.Fatal("token with whitespace succeeded")
	}
}

func TestStaticTokenAuth(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("super-secret-db-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	auth, err := NewAuth(AuthConfig{Mode: "token", TokenFile: tokenFile})
	if err != nil {
		t.Fatalf("NewAuth(token file): %v", err)
	}
	store := NewFakeStore()
	mgr := NewManager(store, "p", "r1", "standard", t.TempDir(), DefaultOpts(), 10, &Metrics{}, ControllerOpts{})
	t.Cleanup(mgr.ShutdownAll)
	srv := NewServer(mgr, nil).WithAuth(auth)
	h := srv.Handler()

	// Unauthenticated healthz stays reachable for kubelet probes.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/healthz = %d, want 200", rec.Code)
	}

	// Missing or wrong bearer token gets 401 with WWW-Authenticate: Bearer.
	for _, hdr := range []string{"", "Basic abc", "Bearer wrong-token", "Bearer "} {
		rec = httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPut, "/v1/tenants/t1", bytes.NewReader([]byte(`{}`)))
		if hdr != "" {
			req.Header.Set("Authorization", hdr)
		}
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("PUT /v1/tenants/t1 (%q) = %d, want 401", hdr, rec.Code)
		}
		if rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("missing WWW-Authenticate: Bearer header")
		}
	}

	// Duplicate Authorization headers are rejected.
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/v1/tenants/t1", bytes.NewReader([]byte(`{}`)))
	req.Header.Add("Authorization", "Bearer super-secret-db-token")
	req.Header.Add("Authorization", "Bearer super-secret-db-token")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("duplicate Authorization headers = %d, want 401", rec.Code)
	}

	// Valid static bearer token authorizes create, tx, query, and query-batch.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPut, "/v1/tenants/t1", bytes.NewReader([]byte(`{}`)))
	req.Header.Set("Authorization", "Bearer super-secret-db-token")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT /v1/tenants/t1 = %d (%s), want 200", rec.Code, rec.Body.String())
	}

	txBody := `{"client":"c1","txid":"tx1","statements":[{"sql":"CREATE TABLE kv(k TEXT)"}]}`
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/t/t1/tx", bytes.NewReader([]byte(txBody)))
	req.Header.Set("Authorization", "Bearer super-secret-db-token")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/t/t1/tx = %d (%s), want 200", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/t/t1/query", bytes.NewReader([]byte(`{"sql":"SELECT 1"}`)))
	req.Header.Set("Authorization", "Bearer super-secret-db-token")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/t/t1/query = %d (%s), want 200", rec.Code, rec.Body.String())
	}

	batchBody := `{"queries":[{"tenant":"t1","sql":"SELECT 1"}]}`
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/query-batch", bytes.NewReader([]byte(batchBody)))
	req.Header.Set("Authorization", "Bearer super-secret-db-token")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/query-batch = %d (%s), want 200", rec.Code, rec.Body.String())
	}
}
