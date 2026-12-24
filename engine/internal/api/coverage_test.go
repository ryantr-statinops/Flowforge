package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ryantr-statinops/Flowforge/engine/internal/extensions"
	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
)

func TestJSONCodecRoundTrip(t *testing.T) {
	codec := JSONCodec{}
	if codec.Name() != "json" {
		t.Fatalf("expected codec name json, got %q", codec.Name())
	}
	data, err := codec.Marshal(map[string]string{"k": "v"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out map[string]string
	if err := codec.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out["k"] != "v" {
		t.Fatalf("round trip mismatch: %v", out)
	}
}

func TestNewGRPCServerConstructs(t *testing.T) {
	server, _ := newAuthenticatedExecutionServer(t)
	grpcSrv := NewGRPCServer(server)
	if grpcSrv == nil {
		t.Fatal("expected non-nil gRPC server")
	}
	grpcSrv.Stop()
}

func TestUnaryAuthInterceptorBranches(t *testing.T) {
	server, _ := newAuthenticatedExecutionServer(t)
	handler := func(_ context.Context, _ any) (any, error) { return "ok", nil }

	resp, err := server.unaryAuthInterceptor(authenticatedContext("secret-token"), nil, nil, handler)
	if err != nil || resp != "ok" {
		t.Fatalf("valid token: resp=%v err=%v", resp, err)
	}
	if _, err := server.unaryAuthInterceptor(context.Background(), nil, nil, handler); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing token: expected Unauthenticated, got %v", err)
	}

	noAuth := NewExecutionServer(nil, nil, nil, time.Second, time.Second)
	if _, err := noAuth.unaryAuthInterceptor(authenticatedContext("secret-token"), nil, nil, handler); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unconfigured auth: expected Unauthenticated, got %v", err)
	}
}

func TestStreamAuthInterceptorBranches(t *testing.T) {
	server, _ := newAuthenticatedExecutionServer(t)
	called := false
	handler := func(_ any, stream grpc.ServerStream) error {
		called = true
		if stream.Context() == nil {
			t.Error("expected authenticated stream context")
		}
		return nil
	}

	good := &fakeServerStream{ctx: authenticatedContext("secret-token")}
	if err := server.streamAuthInterceptor(nil, good, nil, handler); err != nil {
		t.Fatalf("valid token stream: %v", err)
	}
	if !called {
		t.Fatal("stream handler was not called for valid token")
	}

	bad := &fakeServerStream{ctx: context.Background()}
	if err := server.streamAuthInterceptor(nil, bad, nil, handler); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing token stream: expected Unauthenticated, got %v", err)
	}
}

func TestAuthenticatedStreamContext(t *testing.T) {
	want := context.WithValue(context.Background(), struct{ k string }{"test"}, "v")
	stream := &authenticatedStream{ctx: want}
	if stream.Context() != want {
		t.Fatal("expected wrapped context to be returned unchanged")
	}
}

func TestExecutionServiceDescHandlers(t *testing.T) {
	server, _ := newAuthenticatedExecutionServer(t)

	dec := func(v any) error {
		req, ok := v.(*WorkerRegistrationRequest)
		if !ok {
			return errors.New("unexpected request type")
		}
		*req = WorkerRegistrationRequest{WorkerID: "w-desc", TotalCPUCores: 1, TotalMemoryMB: 128}
		return nil
	}
	resp, err := executionServiceDesc.Methods[0].Handler(server, authenticatedContext("secret-token"), dec, nil)
	if err != nil {
		t.Fatalf("RegisterWorker desc handler: %v", err)
	}
	registered, ok := resp.(*WorkerRegistrationResponse)
	if !ok || !registered.Accepted {
		t.Fatalf("expected accepted registration, got %+v", resp)
	}

	if _, err := executionServiceDesc.Methods[0].Handler(struct{}{}, authenticatedContext("secret-token"), dec, nil); status.Code(err) != codes.Internal {
		t.Fatalf("wrong server type: expected Internal, got %v", err)
	}
	for i := range executionServiceDesc.Streams {
		if err := executionServiceDesc.Streams[i].Handler(struct{}{}, &fakeServerStream{ctx: context.Background()}); status.Code(err) != codes.Internal {
			t.Fatalf("stream %d wrong type: expected Internal, got %v", i, err)
		}
	}
	// Correct server type with an unauthenticated stream still reaches the
	// handler implementations and fails authentication there.
	if err := executionServiceDesc.Streams[1].Handler(server, &fakeServerStream{ctx: context.Background(), recvErr: io.EOF}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("StreamTaskLogs desc: expected Unauthenticated, got %v", err)
	}
}

func TestRegisterWorkerValidationBranches(t *testing.T) {
	server, _ := newAuthenticatedExecutionServer(t)
	ctx := authenticatedContext("secret-token")

	resp, err := server.RegisterWorker(ctx, &WorkerRegistrationRequest{TotalCPUCores: 1, TotalMemoryMB: 1})
	if err != nil || resp.Accepted || resp.RejectReason == "" {
		t.Fatalf("empty worker id: resp=%+v err=%v", resp, err)
	}
	resp, err = server.RegisterWorker(ctx, &WorkerRegistrationRequest{WorkerID: "w-bad-capacity"})
	if err != nil || resp.Accepted || resp.RejectReason == "" {
		t.Fatalf("zero capacity: resp=%+v err=%v", resp, err)
	}
}

func TestValidateLeaseOwnershipBranches(t *testing.T) {
	server, registry := newAuthenticatedExecutionServer(t)
	resp, err := server.RegisterWorker(authenticatedContext("secret-token"), &WorkerRegistrationRequest{
		WorkerID: "w-owner", TotalCPUCores: 2, TotalMemoryMB: 512,
	})
	if err != nil || !resp.Accepted {
		t.Fatalf("register owner: %+v %v", resp, err)
	}
	ctx := workerSessionContext("secret-token", "w-owner", resp.SessionToken)
	if _, _, _, err := server.beginWorkerSession(ctx,
		func(scheduler.TaskAssignment) error { return nil },
		func(scheduler.TaskCancellationOrder) error { return nil },
	); err != nil {
		t.Fatalf("begin owner session: %v", err)
	}
	lease := &scheduler.Lease{LeaseID: "lease-own", WorkflowID: "wf-own", TaskID: "t-own"}
	if _, acquired := registry.AcquireWorker(lease, scheduler.ResourceSpec{CPUCores: 1, MemoryMB: 64}); !acquired {
		t.Fatal("expected lease acquisition")
	}

	cases := []struct {
		name       string
		workerID   string
		leaseID    string
		workflowID string
		taskID     string
		wantCode   codes.Code
	}{
		{wantCode: codes.InvalidArgument, name: "empty lease", workerID: "w-owner", leaseID: "", workflowID: "wf-own", taskID: "t-own"},
		{wantCode: codes.PermissionDenied, name: "unknown lease", workerID: "w-owner", leaseID: "lease-missing", workflowID: "wf-own", taskID: "t-own"},
		{wantCode: codes.PermissionDenied, name: "foreign worker", workerID: "w-other", leaseID: "lease-own", workflowID: "wf-own", taskID: "t-own"},
		{wantCode: codes.PermissionDenied, name: "workflow mismatch", workerID: "w-owner", leaseID: "lease-own", workflowID: "wf-other", taskID: "t-own"},
		{wantCode: codes.PermissionDenied, name: "task mismatch", workerID: "w-owner", leaseID: "lease-own", workflowID: "wf-own", taskID: "t-other"},
	}
	for _, tc := range cases {
		if err := server.validateLeaseOwnership(tc.workerID, tc.leaseID, tc.workflowID, tc.taskID); status.Code(err) != tc.wantCode {
			t.Errorf("%s: expected %v, got %v", tc.name, tc.wantCode, err)
		}
	}
	if err := server.validateLeaseOwnership("w-owner", "lease-own", "wf-own", "t-own"); err != nil {
		t.Fatalf("expected ownership validation to pass: %v", err)
	}
}

func TestHTTPHandlerBranches(t *testing.T) {
	reg := scheduler.NewRegistry(15 * time.Second)
	reg.Register(&scheduler.WorkerSession{WorkerID: "w-http", TotalCPUCores: 2, TotalMemoryMB: 1024})
	mgr := scheduler.NewManager(reg, nil, nil)
	auth := extensions.TokenAuthProvider{ExpectedToken: "secret-token"}
	srv := NewHTTPServer(mgr, reg, auth, nil) // nil metrics must be replaced.
	handler := srv.Handler()

	do := func(method, path, body string, authed bool) *httptest.ResponseRecorder {
		var reader io.Reader
		if body != "" {
			reader = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, path, reader)
		if authed {
			req.Header.Set("Authorization", "Bearer secret-token")
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// Health reports the registered worker.
	if rec := do(http.MethodGet, "/healthz", "", false); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"workers":1`) {
		t.Fatalf("health: %d %s", rec.Code, rec.Body.String())
	}
	// Invalid JSON and invalid submissions are rejected.
	if rec := do(http.MethodPost, "/v1/workflows", "{", true); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid json: expected 400, got %d", rec.Code)
	}
	badOp := `{"workflow_id":"wf_bad_op","name":"x","tasks":[{"task_id":"t","entrypoint":"m:t","operator":"bogus"}]}`
	if rec := do(http.MethodPost, "/v1/workflows", badOp, true); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid operator: expected 400, got %d (%s)", rec.Code, rec.Body.String())
	}
	// Successful submit, then duplicate conflicts.
	good := `{"workflow_id":"wf_cov","name":"demo","version":"1.0.0","tasks":[{"task_id":"t1","entrypoint":"m:t1","params":{}}]}`
	if rec := do(http.MethodPost, "/v1/workflows", good, true); rec.Code != http.StatusAccepted {
		t.Fatalf("submit: expected 202, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPost, "/v1/workflows", good, true); rec.Code != http.StatusConflict {
		t.Fatalf("duplicate: expected 409, got %d", rec.Code)
	}
	// Unknown workflow lookups.
	if rec := do(http.MethodGet, "/v1/workflows/nope", "", true); rec.Code != http.StatusNotFound {
		t.Fatalf("get unknown: expected 404, got %d", rec.Code)
	}
	if rec := do(http.MethodGet, "/v1/workflows/nope/lineage", "", true); rec.Code != http.StatusNotFound {
		t.Fatalf("lineage unknown: expected 404, got %d", rec.Code)
	}
	if rec := do(http.MethodGet, "/v1/workflows/nope/logs", "", true); rec.Code != http.StatusNotFound {
		t.Fatalf("logs unknown: expected 404, got %d", rec.Code)
	}
	if rec := do(http.MethodPost, "/v1/workflows/nope/cancel", "", true); rec.Code != http.StatusNotFound {
		t.Fatalf("cancel unknown: expected 404, got %d", rec.Code)
	}
	// Lineage and logs for the known workflow (no log store attached).
	if rec := do(http.MethodGet, "/v1/workflows/wf_cov/lineage", "", true); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "wf_cov") {
		t.Fatalf("lineage: %d %s", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, "/v1/workflows/wf_cov/logs", "", true); rec.Code != http.StatusOK {
		t.Fatalf("logs: expected 200, got %d", rec.Code)
	}
	// Cache stats without an attached cache admin report zeroes.
	if rec := do(http.MethodGet, "/v1/cache/stats", "", true); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"entries":0`) {
		t.Fatalf("cache stats (no admin): %d %s", rec.Code, rec.Body.String())
	}
	// Cancel succeeds and is idempotent at the HTTP layer.
	if rec := do(http.MethodPost, "/v1/workflows/wf_cov/cancel", "", true); rec.Code != http.StatusOK {
		t.Fatalf("cancel: expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodPost, "/v1/workflows/wf_cov/cancel", "", true); rec.Code != http.StatusOK {
		t.Fatalf("second cancel: expected 200, got %d", rec.Code)
	}
}

type failingResponseWriter struct {
	header http.Header
}

func (w *failingResponseWriter) Header() http.Header        { return w.header }
func (w *failingResponseWriter) WriteHeader(statusCode int) {}
func (w *failingResponseWriter) Write([]byte) (int, error)  { return 0, errors.New("write failed") }

func TestWriteJSONEncodeErrorSwallowed(t *testing.T) {
	w := &failingResponseWriter{header: http.Header{}}
	writeJSON(w, http.StatusOK, map[string]string{"k": "v"}) // must not panic
}

func TestLogStoreAppendGuardsAndTrim(t *testing.T) {
	store := NewLogStore()
	store.Append(&TaskLogChunk{Line: "orphan"})
	if got := store.List(""); len(got) != 0 {
		t.Fatalf("expected chunks without workflow_id to be dropped, got %v", got)
	}
	for i := 0; i < maxLogsPerWorkflow+5; i++ {
		store.Append(&TaskLogChunk{WorkflowID: "wf-trim", Line: "x"})
	}
	if got := store.List("wf-trim"); len(got) != maxLogsPerWorkflow {
		t.Fatalf("expected log store trimmed to %d entries, got %d", maxLogsPerWorkflow, len(got))
	}
}
