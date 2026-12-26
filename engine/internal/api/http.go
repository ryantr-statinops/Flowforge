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
	TasksCompleted     atomic.Uint64
	TasksFailed        atomic.Uint64
	TasksRetried       atomic.Uint64
	TasksCached        atomic.Uint64
	LeasesExpired      atomic.Uint64
	CacheHits          atomic.Uint64
	CacheMisses        atomic.Uint64
}

const maxRequestBodyBytes = 1 << 20

// CacheAdmin exposes Merkle cache inspection and eviction operations.
type CacheAdmin interface {
	Stats() (hits, misses uint64)
	EntryCount() int
	Clear() int
}

// HTTPServer exposes the Coordinator REST API and Prometheus metrics endpoint.
type HTTPServer struct {
	manager  *scheduler.Manager
	registry *scheduler.Registry
	auth     extensions.AuthProvider
	metrics  *Metrics
	logs     *LogStore
	cache    CacheAdmin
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

// SetLogStore attaches a LogStore for serving workflow task logs.
func (s *HTTPServer) SetLogStore(logs *LogStore) {
	s.logs = logs
}

// SetCache attaches a CacheAdmin for serving cache stats and clear endpoints.
func (s *HTTPServer) SetCache(cache CacheAdmin) {
	s.cache = cache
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
	mux.HandleFunc("GET /v1/workflows/{id}/logs", s.withAuth(s.handleGetLogs))
	mux.HandleFunc("GET /v1/cache/stats", s.withAuth(s.handleCacheStats))
	mux.HandleFunc("POST /v1/cache/clear", s.withAuth(s.handleCacheClear))
	return mux
}

func (s *HTTPServer) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.auth == nil {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if _, ok := s.auth.Authenticate(token); !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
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
	snap := s.manager.MetricsSnapshot()
	var cacheHits, cacheMisses uint64
	if s.cache != nil {
		cacheHits, cacheMisses = s.cache.Stats()
	}
	if _, err := fmt.Fprintf(
		w,
		"# HELP flowforge_workflows_submitted_total Total workflows submitted\n"+
			"# TYPE flowforge_workflows_submitted_total counter\n"+
			"flowforge_workflows_submitted_total %d\n"+
			"# HELP flowforge_workflows_cancelled_total Total workflows cancelled\n"+
			"# TYPE flowforge_workflows_cancelled_total counter\n"+
			"flowforge_workflows_cancelled_total %d\n"+
			"# HELP flowforge_workers_connected Current connected workers\n"+
			"# TYPE flowforge_workers_connected gauge\n"+
			"flowforge_workers_connected %d\n"+
			"# HELP flowforge_tasks_dispatched_total Total tasks dispatched to workers\n"+
			"# TYPE flowforge_tasks_dispatched_total counter\n"+
			"flowforge_tasks_dispatched_total %d\n"+
			"# HELP flowforge_tasks_completed_total Total tasks completed successfully\n"+
			"# TYPE flowforge_tasks_completed_total counter\n"+
			"flowforge_tasks_completed_total %d\n"+
			"# HELP flowforge_tasks_failed_total Total tasks failed terminally\n"+
			"# TYPE flowforge_tasks_failed_total counter\n"+
			"flowforge_tasks_failed_total %d\n"+
			"# HELP flowforge_tasks_retried_total Total task retries scheduled\n"+
			"# TYPE flowforge_tasks_retried_total counter\n"+
			"flowforge_tasks_retried_total %d\n"+
			"# HELP flowforge_tasks_cached_total Total tasks served from the Merkle cache\n"+
			"# TYPE flowforge_tasks_cached_total counter\n"+
			"flowforge_tasks_cached_total %d\n"+
			"# HELP flowforge_leases_expired_total Total expired or timed-out leases\n"+
			"# TYPE flowforge_leases_expired_total counter\n"+
			"flowforge_leases_expired_total %d\n"+
			"# HELP flowforge_cache_hits_total Total Merkle cache hits\n"+
			"# TYPE flowforge_cache_hits_total counter\n"+
			"flowforge_cache_hits_total %d\n"+
			"# HELP flowforge_cache_misses_total Total Merkle cache misses\n"+
			"# TYPE flowforge_cache_misses_total counter\n"+
			"flowforge_cache_misses_total %d\n"+
			"# HELP flowforge_active_leases Current active task leases\n"+
			"# TYPE flowforge_active_leases gauge\n"+
			"flowforge_active_leases %d\n"+
			"# HELP flowforge_active_workflows Current active workflow runs\n"+
			"# TYPE flowforge_active_workflows gauge\n"+
			"flowforge_active_workflows %d\n",
		s.metrics.WorkflowsSubmitted.Load(),
		s.metrics.WorkflowsCancelled.Load(),
		s.registry.WorkerCount(),
		snap.TasksDispatched,
		snap.TasksCompleted,
		snap.TasksFailed,
		snap.TasksRetried,
		snap.TasksCached,
		snap.LeasesExpired,
		cacheHits,
		cacheMisses,
		snap.ActiveLeases,
		snap.ActiveWorkflows,
	); err != nil {
		return
	}
}

func (s *HTTPServer) handleSubmitWorkflow(w http.ResponseWriter, r *http.Request) {
	defer func() {
		if err := r.Body.Close(); err != nil {
			// The request has already been handled; a close error cannot be reported.
			return
		}
	}()
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	var sub scheduler.WorkflowSubmission
	if err := json.NewDecoder(r.Body).Decode(&sub); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload"})
		return
	}

	if header := r.Header.Get(scheduler.TraceIDHeader); scheduler.ValidTraceID(header) {
		sub.TraceID = header
	}
	sub.TraceID = scheduler.NormalizeTraceID(sub.TraceID)
	wfID, err := s.manager.SubmitWorkflow(scheduler.WithTraceID(r.Context(), sub.TraceID), &sub)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, scheduler.ErrDuplicateWorkflow) {
			status = http.StatusConflict
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}

	s.metrics.WorkflowsSubmitted.Add(1)
	w.Header().Set(scheduler.TraceIDHeader, sub.TraceID)
	writeJSON(w, http.StatusAccepted, map[string]string{
		"workflow_id": wfID,
		"trace_id":    sub.TraceID,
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

func (s *HTTPServer) handleGetLogs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, ok := s.manager.GetWorkflow(id); !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "workflow not found"})
		return
	}
	logs := []TaskLogChunk{}
	if s.logs != nil {
		logs = s.logs.List(id)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"workflow_id": id,
		"logs":        logs,
	})
}

func (s *HTTPServer) handleCacheStats(w http.ResponseWriter, _ *http.Request) {
	if s.cache == nil {
		writeJSON(w, http.StatusOK, map[string]any{"entries": 0, "hits": 0, "misses": 0})
		return
	}
	hits, misses := s.cache.Stats()
	writeJSON(w, http.StatusOK, map[string]any{
		"entries": s.cache.EntryCount(),
		"hits":    hits,
		"misses":  misses,
	})
}

func (s *HTTPServer) handleCacheClear(w http.ResponseWriter, _ *http.Request) {
	cleared := 0
	if s.cache != nil {
		cleared = s.cache.Clear()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"cleared": cleared,
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		return
	}
}
