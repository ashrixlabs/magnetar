package http

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	nethttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/ingestion/adminservice"
	"github.com/ashrixlabs/magnetar/internal/metrics"
	"github.com/ashrixlabs/magnetar/internal/testutil"
	httpauth "github.com/ashrixlabs/magnetar/internal/transport/http/auth"
)

type objectStoreStub struct{ adminservice.ObjectGetter }

func (*objectStoreStub) Get(context.Context, string) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("content")), nil
}

func testDependencies(t *testing.T, hash string) Dependencies {
	t.Helper()
	testDB := testutil.NewTestDB(t)
	repos := testDB.Repositories()
	agentService := agent.NewAgentService(repos.Agents, repos.AgentConfigs, time.Hour)
	sourceService := agent.NewSourceService(repos.Sources, repos.Agents, repos.AgentConfigs)
	admin := adminservice.NewAdminService(repos.Versions, repos.UploadSessions, repos.ContentObjects, &objectStoreStub{})
	return Dependencies{
		AgentService: agentService, SourceService: sourceService, AdminIngestion: admin,
		AdminHash:   hash,
		Metrics:     metrics.New(),
		DBPing:      func(context.Context) error { return nil },
		StoragePing: func(context.Context) error { return nil },
	}
}

func testDependenciesWithHash(t *testing.T, hash string) Dependencies {
	return testDependencies(t, hash)
}

func hashPasswordForTest(password string) (string, error) {
	return httpauth.HashPassword(password)
}

func TestServerPublicEndpointsAndValidation(t *testing.T) {
	// Use auth.HashPassword directly through a package import in the test setup.
	hash, err := hashPasswordForTest("test-admin-password")
	if err != nil {
		t.Fatal(err)
	}
	deps := testDependenciesWithHash(t, hash)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), deps)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{nethttp.MethodGet, "/healthz", nethttp.StatusOK},
		{nethttp.MethodGet, "/readyz", nethttp.StatusOK},
		{nethttp.MethodGet, "/metrics", nethttp.StatusOK},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			srv.handler.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, tc.want, rec.Body.String())
			}
			if rec.Header().Get("X-Request-ID") == "" {
				t.Error("X-Request-ID header missing")
			}
		})
	}

	if _, err := New(ctx, nil, Dependencies{}); err == nil {
		t.Error("New with missing dependencies should fail")
	}
}

func TestProtectedRoutesRequireAuthentication(t *testing.T) {
	hash, err := hashPasswordForTest("test-admin-password")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), testDependencies(t, hash))
	if err != nil {
		t.Fatal(err)
	}

	id := "00000000-0000-0000-0000-000000000001"
	routes := []struct {
		method, path string
	}{
		{nethttp.MethodPost, "/api/logout"},
		{nethttp.MethodGet, "/api/session"},
		{nethttp.MethodPost, "/api/sources"},
		{nethttp.MethodGet, "/api/sources"},
		{nethttp.MethodGet, "/api/sources/" + id},
		{nethttp.MethodPatch, "/api/sources/" + id},
		{nethttp.MethodDelete, "/api/sources/" + id},
		{nethttp.MethodGet, "/api/agents"},
		{nethttp.MethodGet, "/api/agents/" + id},
		{nethttp.MethodGet, "/api/agents/" + id + "/config"},
		{nethttp.MethodGet, "/api/agents/" + id + "/config/revisions"},
		{nethttp.MethodPost, "/api/agents/" + id + "/credentials/rotate"},
		{nethttp.MethodGet, "/api/versions"},
		{nethttp.MethodGet, "/api/versions/" + id},
		{nethttp.MethodGet, "/api/versions/" + id + "/content"},
		{nethttp.MethodGet, "/api/uploads"},
		{nethttp.MethodGet, "/api/uploads/" + id},
	}
	for _, route := range routes {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			srv.handler.ServeHTTP(rec, httptest.NewRequest(route.method, route.path, nil))
			if rec.Code != nethttp.StatusUnauthorized {
				t.Fatalf("status = %d, want 401; body=%s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestLoginSessionCSRFAndLogout(t *testing.T) {
	const password = "test-admin-password"
	hash, err := hashPasswordForTest(password)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), testDependencies(t, hash))
	if err != nil {
		t.Fatal(err)
	}

	login := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		srv.handler.ServeHTTP(rec, httptest.NewRequest(nethttp.MethodPost, "/auth/login", bytes.NewBufferString(body)))
		return rec
	}
	if rec := login(`{"password":"wrong-password"}`); rec.Code != nethttp.StatusUnauthorized {
		t.Fatalf("bad login status = %d, want 401", rec.Code)
	}
	rec := login(`{"password":"` + password + `"}`)
	if rec.Code != nethttp.StatusOK {
		t.Fatalf("login status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var loginBody struct {
		CSRF string `json:"csrf_token"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &loginBody); err != nil {
		t.Fatal(err)
	}
	if loginBody.CSRF == "" {
		t.Fatal("login response missing csrf_token")
	}
	cookies := rec.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatal("login did not set session cookie")
	}

	sessionReq := httptest.NewRequest(nethttp.MethodGet, "/api/session", nil)
	sessionReq.AddCookie(cookies[0])
	sessionRec := httptest.NewRecorder()
	srv.handler.ServeHTTP(sessionRec, sessionReq)
	if sessionRec.Code != nethttp.StatusOK {
		t.Fatalf("session status = %d, want 200; body=%s", sessionRec.Code, sessionRec.Body.String())
	}

	post := httptest.NewRequest(nethttp.MethodPost, "/api/logout", nil)
	post.AddCookie(cookies[0])
	post.Header.Set("X-CSRF-Token", "missing")
	postRec := httptest.NewRecorder()
	srv.handler.ServeHTTP(postRec, post)
	if postRec.Code != nethttp.StatusForbidden {
		t.Fatalf("missing CSRF status = %d, want 403", postRec.Code)
	}

	post = httptest.NewRequest(nethttp.MethodPost, "/api/logout", nil)
	post.AddCookie(cookies[0])
	post.Header.Set("X-CSRF-Token", loginBody.CSRF)
	postRec = httptest.NewRecorder()
	srv.handler.ServeHTTP(postRec, post)
	if postRec.Code != nethttp.StatusNoContent {
		t.Fatalf("logout status = %d, want 204; body=%s", postRec.Code, postRec.Body.String())
	}
}

func TestAuthenticatedEndpoints(t *testing.T) {
	hash, err := hashPasswordForTest("test-admin-password")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv, err := New(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)), testDependencies(t, hash))
	if err != nil {
		t.Fatal(err)
	}

	loginRec := httptest.NewRecorder()
	srv.handler.ServeHTTP(loginRec, httptest.NewRequest(nethttp.MethodPost, "/auth/login",
		bytes.NewBufferString(`{"password":"test-admin-password"}`)))
	if loginRec.Code != nethttp.StatusOK {
		t.Fatalf("login status = %d: %s", loginRec.Code, loginRec.Body.String())
	}
	cookies := loginRec.Result().Cookies()
	var body struct {
		CSRF string `json:"csrf_token"`
	}
	if err := json.Unmarshal(loginRec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}

	id := "00000000-0000-0000-0000-000000000001"
	routes := []struct {
		method, path string
	}{
		{nethttp.MethodGet, "/api/session"},
		{nethttp.MethodGet, "/api/sources"},
		{nethttp.MethodGet, "/api/sources/" + id},
		{nethttp.MethodGet, "/api/agents"},
		{nethttp.MethodGet, "/api/agents/" + id},
		{nethttp.MethodGet, "/api/agents/" + id + "/config"},
		{nethttp.MethodGet, "/api/agents/" + id + "/config/revisions"},
		{nethttp.MethodGet, "/api/versions"},
		{nethttp.MethodGet, "/api/versions/" + id},
		{nethttp.MethodGet, "/api/versions/" + id + "/content"},
		{nethttp.MethodGet, "/api/uploads"},
		{nethttp.MethodGet, "/api/uploads/" + id},
	}
	for _, route := range routes {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			req := httptest.NewRequest(route.method, route.path, nil)
			req.AddCookie(cookies[0])
			rec := httptest.NewRecorder()
			srv.handler.ServeHTTP(rec, req)
			if rec.Code == nethttp.StatusUnauthorized || rec.Code == nethttp.StatusForbidden {
				t.Fatalf("unexpected auth failure %d: %s", rec.Code, rec.Body.String())
			}
		})
	}

	unsafe := []struct {
		method, path, body string
	}{
		{nethttp.MethodPost, "/api/sources", `{}`},
		{nethttp.MethodPatch, "/api/sources/" + id, `{}`},
		{nethttp.MethodDelete, "/api/sources/" + id, ``},
		{nethttp.MethodPost, "/api/agents/" + id + "/credentials/rotate", ``},
	}
	for _, route := range unsafe {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			req := httptest.NewRequest(route.method, route.path, bytes.NewBufferString(route.body))
			req.AddCookie(cookies[0])
			req.Header.Set("X-CSRF-Token", body.CSRF)
			rec := httptest.NewRecorder()
			srv.handler.ServeHTTP(rec, req)
			if rec.Code == nethttp.StatusUnauthorized || rec.Code == nethttp.StatusForbidden {
				t.Fatalf("unexpected auth failure %d: %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestMiddlewareRequestIDRecoveryAndServeNilListener(t *testing.T) {
	panicHandler := nethttp.HandlerFunc(func(nethttp.ResponseWriter, *nethttp.Request) { panic("boom") })
	handler := Chain(panicHandler, RequestID, Recovery(slog.New(slog.NewTextHandler(io.Discard, nil))))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(nethttp.MethodGet, "/", nil)
	req.Header.Set("X-Request-ID", "test-request")
	handler.ServeHTTP(rec, req)
	if rec.Code != nethttp.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if rec.Header().Get("X-Request-ID") != "test-request" {
		t.Fatalf("request ID = %q", rec.Header().Get("X-Request-ID"))
	}
	if !strings.Contains(rec.Body.String(), "internal error") {
		t.Fatalf("unexpected recovery body: %s", rec.Body.String())
	}

	srv := &Server{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := srv.Serve(nil); err == nil {
		t.Error("Serve(nil) should fail")
	}
}
