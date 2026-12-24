package api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/cache"
	"github.com/ryantr-statinops/Flowforge/engine/internal/extensions"
	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
)

func TestHTTPWorkflowLifecycleAndAuth(t *testing.T) {
	reg := scheduler.NewRegistry(15 * time.Second)
	mc := cache.NewMerkleCache()
	mgr := scheduler.NewManager(reg, nil, mc)
	logs := NewLogStore()
	auth := extensions.TokenAuthProvider{ExpectedToken: "secret-token"}
	srv := NewHTTPServer(mgr, reg, auth, &Metrics{})
	srv.SetLogStore(logs)
	srv.SetCache(mc)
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
	req = httptest.NewRequest(http.MethodGet, "/v1/workflows/wf_http_1", http.NoBody)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	// Metrics endpoint (public)
	req = httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "flowforge_workflows_submitted_total 1") {
		t.Fatalf("unexpected metrics response: %d %s", rec.Code, rec.Body.String())
	}

	// Logs endpoint
	logs.Append(&TaskLogChunk{WorkflowID: "wf_http_1", TaskID: "t1", Stream: "stdout", Line: "hello quant"})
	req = httptest.NewRequest(http.MethodGet, "/v1/workflows/wf_http_1/logs", http.NoBody)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hello quant") {
		t.Fatalf("unexpected logs response: %d %s", rec.Code, rec.Body.String())
	}

	// Cache stats & clear
	req = httptest.NewRequest(http.MethodGet, "/v1/cache/stats", http.NoBody)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"entries":0`) {
		t.Fatalf("unexpected cache stats response: %d %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/v1/cache/clear", http.NoBody)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"cleared":0`) {
		t.Fatalf("unexpected cache clear response: %d %s", rec.Code, rec.Body.String())
	}
}

func TestHTTPAuthFailsClosedWithoutProvider(t *testing.T) {
	reg := scheduler.NewRegistry(15 * time.Second)
	mgr := scheduler.NewManager(reg, nil, nil)
	srv := NewHTTPServer(mgr, reg, nil, &Metrics{})
	handler := srv.Handler()
	req := httptest.NewRequest(http.MethodPost, "/v1/workflows", bytes.NewBufferString(`{}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth provider, got %d", rec.Code)
	}
}

func TestHTTPRejectsOversizedRequestBody(t *testing.T) {
	reg := scheduler.NewRegistry(15 * time.Second)
	mgr := scheduler.NewManager(reg, nil, nil)
	auth := extensions.TokenAuthProvider{ExpectedToken: "secret-token"}
	srv := NewHTTPServer(mgr, reg, auth, &Metrics{})
	handler := srv.Handler()
	oversized := `{"workflow_id":"wf_big","name":"demo","tasks":[],"padding":"` + strings.Repeat("x", maxRequestBodyBytes+1) + `"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/workflows", bytes.NewBufferString(oversized))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestMetricsExpositionIncludesTaskLifecycleSeries(t *testing.T) {
	reg := scheduler.NewRegistry(15 * time.Second)
	reg.Register(&scheduler.WorkerSession{WorkerID: "w_metrics", TotalCPUCores: 2, TotalMemoryMB: 1024})
	mgr := scheduler.NewManager(reg, nil, nil)
	auth := extensions.TokenAuthProvider{ExpectedToken: "secret-token"}
	srv := NewHTTPServer(mgr, reg, auth, &Metrics{})
	handler := srv.Handler()

	body := `{"workflow_id":"wf_metrics","name":"demo","version":"1.0.0","tasks":[{"task_id":"t1","entrypoint":"m:t1","params":{}}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/workflows", bytes.NewBufferString(body))
	req.Header.Set("Authorization", "Bearer secret-token")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d (%s)", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/metrics", http.NoBody)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	out := rec.Body.String()
	for _, want := range []string{
		"flowforge_workflows_submitted_total 1",
		"flowforge_workflows_cancelled_total 0",
		"flowforge_workers_connected 1",
		"flowforge_tasks_dispatched_total 0",
		"flowforge_tasks_completed_total 0",
		"flowforge_tasks_failed_total 0",
		"flowforge_tasks_retried_total 0",
		"flowforge_tasks_cached_total 0",
		"flowforge_leases_expired_total 0",
		"flowforge_cache_hits_total 0",
		"flowforge_cache_misses_total 0",
		"flowforge_active_leases 0",
		"flowforge_active_workflows 1",
		"# TYPE flowforge_tasks_dispatched_total counter",
		"# TYPE flowforge_active_workflows gauge",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics exposition missing %q\n%s", want, out)
		}
	}
}
