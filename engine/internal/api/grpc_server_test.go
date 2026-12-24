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
	recvErr error
}

func (f *fakeServerStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeServerStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeServerStream) SetTrailer(metadata.MD)       {}
func (f *fakeServerStream) Context() context.Context     { return f.ctx }
func (f *fakeServerStream) SendMsg(any) error            { return nil }
func (f *fakeServerStream) RecvMsg(any) error            { return f.recvErr }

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

	authenticated := &fakeServerStream{ctx: authenticatedContext("secret-token"), recvErr: io.EOF}
	if err := server.EstablishSession(authenticated); err != nil {
		t.Fatalf("correct token with immediate EOF: %v", err)
	}
}

func TestStreamTaskLogsRequiresBearerToken(t *testing.T) {
	server, _ := newAuthenticatedExecutionServer(t)
	stream := &fakeServerStream{ctx: context.Background(), recvErr: io.EOF}
	if err := server.StreamTaskLogs(stream); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}
}
