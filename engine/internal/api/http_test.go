package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/extensions"
	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
)

func TestHTTPWorkflowLifecycleAndAuth(t *testing.T) {
	reg := scheduler.NewRegistry(15 * time.Second)
	mgr := scheduler.NewManager(reg, nil, nil)
	auth := extensions.TokenAuthProvider{ExpectedToken: "secret-token"}
	srv := NewHTTPServer(mgr, reg, auth, &Metrics{})
	handler := srv.Handler()

	// Unauthorized without token
	req := httptest.NewRequest(http.MethodPost, "/v1/workflows", bytes.NewBufferString(`{}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// Authorized submit
	body := `{"workflow_id":"wf_http_1","name":"demo","version":"1.0.0","tasks":[{"task_id":"t1","entrypoint":"m:t1","params":{}}]}`
	req = httptest.NewRequest(http.MethodPost, "/v1/workflows", bytes.NewBufferString(body))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d (%s)", rec.Code, rec.Body.String())
	}

	// Get workflow
	req = httptest.NewRequest(http.MethodGet, "/v1/workflows/wf_http_1", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	// Metrics endpoint (public)
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "flowforge_workflows_submitted_total 1") {
		t.Fatalf("unexpected metrics response: %d %s", rec.Code, rec.Body.String())
	}
}
