package api

import (
	"context"
	"io"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ryantr-statinops/Flowforge/engine/internal/extensions"
	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
)

type fakeServerStream struct {
	ctx     context.Context
	recv    func(any) error
	recvErr error
}

func (f *fakeServerStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeServerStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeServerStream) SetTrailer(metadata.MD)       {}
func (f *fakeServerStream) Context() context.Context     { return f.ctx }
func (f *fakeServerStream) SendMsg(any) error            { return nil }
func (f *fakeServerStream) RecvMsg(m any) error {
	if f.recv != nil {
		return f.recv(m)
	}
	return f.recvErr
}

var _ grpc.ServerStream = (*fakeServerStream)(nil)

func newAuthenticatedExecutionServer(t *testing.T) (*ExecutionServer, *scheduler.Registry) {
	t.Helper()
	registry := scheduler.NewRegistry(15 * time.Second)
	manager := scheduler.NewManager(registry, nil, nil)
	server := NewExecutionServer(manager, registry, nil, 5*time.Second, 15*time.Second)
	server.SetAuthProvider(extensions.TokenAuthProvider{ExpectedToken: "secret-token"})
	return server, registry
}

func authenticatedContext(token string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
}

func workerSessionContext(token, workerID, sessionToken string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer "+token,
		"x-worker-id", workerID,
		"x-worker-token", sessionToken,
	))
}

func TestRegisterWorkerRequiresBearerToken(t *testing.T) {
	server, registry := newAuthenticatedExecutionServer(t)
	req := &WorkerRegistrationRequest{WorkerID: "w1", TotalCPUCores: 2, TotalMemoryMB: 1024}

	if _, err := server.RegisterWorker(context.Background(), req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing token: expected Unauthenticated, got %v", err)
	}
	if _, err := server.RegisterWorker(authenticatedContext("wrong"), req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong token: expected Unauthenticated, got %v", err)
	}
	resp, err := server.RegisterWorker(authenticatedContext("secret-token"), req)
	if err != nil || !resp.Accepted {
		t.Fatalf("correct token: resp=%+v err=%v", resp, err)
	}
	if registry.WorkerCount() != 1 {
		t.Fatalf("expected one registered worker, got %d", registry.WorkerCount())
	}
}

func TestEstablishSessionRequiresBearerToken(t *testing.T) {
	server, _ := newAuthenticatedExecutionServer(t)

	unauthenticated := &fakeServerStream{ctx: context.Background(), recvErr: io.EOF}
	if err := server.EstablishSession(unauthenticated); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing token: expected Unauthenticated, got %v", err)
	}

	resp, err := server.RegisterWorker(authenticatedContext("secret-token"), &WorkerRegistrationRequest{
		WorkerID:      "w1",
		TotalCPUCores: 2,
		TotalMemoryMB: 1024,
	})
	if err != nil || !resp.Accepted || resp.SessionToken == "" {
		t.Fatalf("register worker: resp=%+v err=%v", resp, err)
	}
	sessionCtx := workerSessionContext("secret-token", "w1", resp.SessionToken)
	authenticated := &fakeServerStream{ctx: sessionCtx, recvErr: io.EOF}
	if err := server.EstablishSession(authenticated); err != nil {
		t.Fatalf("correct token with immediate EOF: %v", err)
	}
}

func TestWorkerSessionBindingReusesRegisteredCapacity(t *testing.T) {
	server, registry := newAuthenticatedExecutionServer(t)
	resp, err := server.RegisterWorker(authenticatedContext("secret-token"), &WorkerRegistrationRequest{
		WorkerID:      "w-capacity",
		TotalCPUCores: 7,
		TotalMemoryMB: 1234,
	})
	if err != nil || !resp.Accepted {
		t.Fatalf("register worker: resp=%+v err=%v", resp, err)
	}
	ctx := workerSessionContext("secret-token", "w-capacity", resp.SessionToken)
	workerID, _, session, err := server.beginWorkerSession(ctx,
		func(scheduler.TaskAssignment) error { return nil },
		func(scheduler.TaskCancellationOrder) error { return nil },
	)
	if err != nil {
		t.Fatalf("begin worker session: %v", err)
	}
	if workerID != "w-capacity" || session.TotalCPUCores != 7 || session.TotalMemoryMB != 1234 {
		t.Fatalf("expected registered capacity to be reused, got id=%s session=%+v", workerID, session)
	}
	if _, _, _, err := server.beginWorkerSession(ctx,
		func(scheduler.TaskAssignment) error { return nil },
		func(scheduler.TaskCancellationOrder) error { return nil },
	); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("second active session: expected FailedPrecondition, got %v", err)
	}
	stored, ok := registry.WorkerByID("w-capacity")
	if !ok || stored.PushAssignment == nil {
		t.Fatalf("expected bound worker session in registry, got %+v ok=%v", stored, ok)
	}
}

func TestEstablishSessionRejectsSpoofedWorkerID(t *testing.T) {
	server, _ := newAuthenticatedExecutionServer(t)
	resp, err := server.RegisterWorker(authenticatedContext("secret-token"), &WorkerRegistrationRequest{
		WorkerID:      "w-spoof",
		TotalCPUCores: 2,
		TotalMemoryMB: 512,
	})
	if err != nil || !resp.Accepted {
		t.Fatalf("register worker: resp=%+v err=%v", resp, err)
	}
	sent := false
	stream := &fakeServerStream{
		ctx: workerSessionContext("secret-token", "w-spoof", resp.SessionToken),
		recv: func(m any) error {
			if sent {
				return io.EOF
			}
			sent = true
			msg, ok := m.(*WorkerMessageEnvelope)
			if !ok {
				return status.Error(codes.Internal, "unexpected message type")
			}
			msg.WorkerID = "w-other"
			return nil
		},
	}
	if err := server.EstablishSession(stream); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for spoofed worker_id, got %v", err)
	}
}

func TestStreamTaskLogsRequiresWorkerCredentials(t *testing.T) {
	server, _ := newAuthenticatedExecutionServer(t)
	stream := &fakeServerStream{ctx: authenticatedContext("secret-token"), recvErr: io.EOF}
	if err := server.StreamTaskLogs(stream); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated without worker session credentials, got %v", err)
	}
}

func TestStreamTaskLogsRejectsForeignLease(t *testing.T) {
	server, registry := newAuthenticatedExecutionServer(t)
	resp, err := server.RegisterWorker(authenticatedContext("secret-token"), &WorkerRegistrationRequest{
		WorkerID:      "w-logs",
		TotalCPUCores: 2,
		TotalMemoryMB: 512,
	})
	if err != nil || !resp.Accepted {
		t.Fatalf("register worker: resp=%+v err=%v", resp, err)
	}
	ownerCtx := workerSessionContext("secret-token", "w-logs", resp.SessionToken)
	if _, _, _, err := server.beginWorkerSession(ownerCtx,
		func(scheduler.TaskAssignment) error { return nil },
		func(scheduler.TaskCancellationOrder) error { return nil },
	); err != nil {
		t.Fatalf("begin worker session: %v", err)
	}
	lease := &scheduler.Lease{LeaseID: "lease-logs", WorkflowID: "wf-logs", TaskID: "t-logs"}
	if _, ok := registry.AcquireWorker(lease, scheduler.ResourceSpec{CPUCores: 1, MemoryMB: 64}); !ok {
		t.Fatal("expected lease acquisition")
	}

	otherResp, err := server.RegisterWorker(authenticatedContext("secret-token"), &WorkerRegistrationRequest{
		WorkerID:      "w-foreign",
		TotalCPUCores: 2,
		TotalMemoryMB: 512,
	})
	if err != nil || !otherResp.Accepted {
		t.Fatalf("register foreign worker: resp=%+v err=%v", otherResp, err)
	}
	foreignCtx := workerSessionContext("secret-token", "w-foreign", otherResp.SessionToken)
	if _, _, _, err := server.beginWorkerSession(foreignCtx,
		func(scheduler.TaskAssignment) error { return nil },
		func(scheduler.TaskCancellationOrder) error { return nil },
	); err != nil {
		t.Fatalf("begin foreign worker session: %v", err)
	}
	sent := false
	foreignStream := &fakeServerStream{
		ctx: foreignCtx,
		recv: func(m any) error {
			if sent {
				return io.EOF
			}
			sent = true
			chunk, ok := m.(*TaskLogChunk)
			if !ok {
				return status.Error(codes.Internal, "unexpected message type")
			}
			chunk.WorkflowID = "wf-logs"
			chunk.TaskID = "t-logs"
			chunk.LeaseID = "lease-logs"
			return nil
		},
	}
	if err := server.StreamTaskLogs(foreignStream); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for foreign lease log, got %v", err)
	}
	if len(server.LogStore().List("wf-logs")) != 0 {
		t.Fatal("expected foreign log chunk to be rejected")
	}

	ownerStream := &fakeServerStream{
		ctx: ownerCtx,
		recv: func(m any) error {
			if sent {
				return io.EOF
			}
			sent = true
			chunk, ok := m.(*TaskLogChunk)
			if !ok {
				return status.Error(codes.Internal, "unexpected message type")
			}
			chunk.WorkflowID = "wf-logs"
			chunk.TaskID = "t-logs"
			chunk.LeaseID = "lease-logs"
			chunk.Line = "owned log"
			return nil
		},
	}
	// Reset the shared sent flag before the owner stream.
	sent = false
	if err := server.StreamTaskLogs(ownerStream); err != nil {
		t.Fatalf("expected owner log stream to succeed: %v", err)
	}
	logs := server.LogStore().List("wf-logs")
	if len(logs) != 1 || logs[0].Line != "owned log" {
		t.Fatalf("expected owned log chunk to be stored, got %+v", logs)
	}
}
