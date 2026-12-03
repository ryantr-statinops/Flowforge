package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/ryantr-statinops/Flowforge/engine/internal/extensions"
	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
)

// Metrics tracks lightweight Prometheus-compatible counters without external dependencies.
type Metrics struct {
	WorkflowsSubmitted atomic.Uint64
	WorkflowsCancelled atomic.Uint64
	TasksDispatched    atomic.Uint64
}

// HTTPServer exposes the Coordinator REST API and Prometheus metrics endpoint.
type HTTPServer struct {
	manager  *scheduler.Manager
	registry *scheduler.Registry
	auth     extensions.AuthProvider
	metrics  *Metrics
}

// NewHTTPServer constructs an HTTPServer wired to the scheduler and auth provider.
func NewHTTPServer(
	manager *scheduler.Manager,
	registry *scheduler.Registry,
	auth extensions.AuthProvider,
	metrics *Metrics,
) *HTTPServer {
	if metrics == nil {
		metrics = &Metrics{}
	}
	return &HTTPServer{
		manager:  manager,
		registry: registry,
		auth:     auth,
		metrics:  metrics,
	}
}

// Handler returns the configured http.Handler with auth middleware.
func (s *HTTPServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("POST /v1/workflows", s.withAuth(s.handleSubmitWorkflow))
	mux.HandleFunc("GET /v1/workflows/{id}", s.withAuth(s.handleGetWorkflow))
	mux.HandleFunc("POST /v1/workflows/{id}/cancel", s.withAuth(s.handleCancelWorkflow))
	mux.HandleFunc("GET /v1/workflows/{id}/lineage", s.withAuth(s.handleGetLineage))
	return mux
}

func (s *HTTPServer) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.auth != nil {
			token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if _, ok := s.auth.Authenticate(token); !ok {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
		}
		next(w, r)
	}
}

func (s *HTTPServer) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"workers": s.registry.WorkerCount(),
	})
}

func (s *HTTPServer) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintf(
		w,
		"# HELP flowforge_workflows_submitted_total Total workflows submitted\n"+
			"# TYPE flowforge_workflows_submitted_total counter\n"+
			"flowforge_workflows_submitted_total %d\n"+
			"# HELP flowforge_workflows_cancelled_total Total workflows cancelled\n"+
			"# TYPE flowforge_workflows_cancelled_total counter\n"+
			"flowforge_workflows_cancelled_total %d\n"+
			"# HELP flowforge_workers_connected Current connected workers\n"+
			"# TYPE flowforge_workers_connected gauge\n"+
			"flowforge_workers_connected %d\n",
		s.metrics.WorkflowsSubmitted.Load(),
		s.metrics.WorkflowsCancelled.Load(),
		s.registry.WorkerCount(),
	)
}

func (s *HTTPServer) handleSubmitWorkflow(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var sub scheduler.WorkflowSubmission
	if err := json.NewDecoder(r.Body).Decode(&sub); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload"})
		return
	}

	wfID, err := s.manager.SubmitWorkflow(r.Context(), sub)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, scheduler.ErrDuplicateWorkflow) {
			status = http.StatusConflict
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}

	s.metrics.WorkflowsSubmitted.Add(1)
	writeJSON(w, http.StatusAccepted, map[string]string{
		"workflow_id": wfID,
		"status":      "RUNNING",
	})
}

func (s *HTTPServer) handleGetWorkflow(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	snap, ok := s.manager.GetWorkflow(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "workflow not found"})
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *HTTPServer) handleCancelWorkflow(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.manager.CancelWorkflow(r.Context(), id); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	s.metrics.WorkflowsCancelled.Add(1)
	writeJSON(w, http.StatusOK, map[string]string{
		"workflow_id": id,
		"status":      "CANCELLED",
	})
}

func (s *HTTPServer) handleGetLineage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	snap, ok := s.manager.GetWorkflow(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "workflow not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"workflow_id":   snap.WorkflowID,
		"partition_key": snap.PartitionKey,
		"status":        snap.Status,
		"tasks":         snap.Tasks,
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
