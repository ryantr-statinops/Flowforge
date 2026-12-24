package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ryantr-statinops/Flowforge/engine/internal/extensions"
	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
)

type principalContextKey struct{}

// JSONCodec enables JSON-encoded payloads over standard HTTP/2 gRPC streams
// without requiring generated protoc bindings during early development.
type JSONCodec struct{}

// Marshal encodes v as JSON.
func (JSONCodec) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

// Unmarshal decodes JSON bytes into v.
func (JSONCodec) Unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

// Name returns the gRPC codec subtype name.
func (JSONCodec) Name() string {
	return "json"
}

// WorkerRegistrationRequest mirrors proto WorkerRegistrationRequest.
type WorkerRegistrationRequest struct {
	WorkerID      string   `json:"worker_id"`
	Hostname      string   `json:"hostname"`
	Version       string   `json:"version"`
	Tags          []string `json:"tags,omitempty"`
	TotalMemoryMB int64    `json:"total_memory_mb"`
	TotalCPUCores int32    `json:"total_cpu_cores"`
	GPUAvailable  bool     `json:"gpu_available"`
}

// WorkerRegistrationResponse mirrors proto WorkerRegistrationResponse.
type WorkerRegistrationResponse struct {
	RejectReason        string `json:"reject_reason,omitempty"`
	HeartbeatIntervalMs int32  `json:"heartbeat_interval_ms"`
	LeaseTTLMs          int32  `json:"lease_ttl_ms"`
	Accepted            bool   `json:"accepted"`
}

// HeartbeatPayload mirrors proto Heartbeat.
type HeartbeatPayload struct {
	TimestampUnixMs   int64 `json:"timestamp_unix_ms"`
	ActiveTasks       int32 `json:"active_tasks"`
	AvailableCPUCores int32 `json:"available_cpu_cores"`
	AvailableMemoryMB int64 `json:"available_memory_mb"`
}

// WorkerMessageEnvelope mirrors proto WorkerMessage.
type WorkerMessageEnvelope struct {
	Heartbeat  *HeartbeatPayload     `json:"heartbeat,omitempty"`
	Completion *scheduler.TaskReport `json:"completion,omitempty"`
	WorkerID   string                `json:"worker_id"`
}

// HeartbeatAckPayload mirrors proto HeartbeatAck.
type HeartbeatAckPayload struct {
	ServerTimeUnixMs int64 `json:"server_time_unix_ms"`
}

// CoordinatorMessageEnvelope mirrors proto CoordinatorMessage.
type CoordinatorMessageEnvelope struct {
	Lease        *scheduler.TaskAssignment        `json:"lease,omitempty"`
	Cancel       *scheduler.TaskCancellationOrder `json:"cancel,omitempty"`
	HeartbeatAck *HeartbeatAckPayload             `json:"heartbeat_ack,omitempty"`
}

// ExecutionServer implements the flowforge.v1.ExecutionService gRPC service.
type ExecutionServer struct {
	manager     *scheduler.Manager
	registry    *scheduler.Registry
	auth        extensions.AuthProvider
	logs        *LogStore
	logger      *slog.Logger
	heartbeatMs int32
	leaseTTLMs  int32
}

// NewExecutionServer constructs an ExecutionServer.
func NewExecutionServer(
	manager *scheduler.Manager,
	registry *scheduler.Registry,
	logger *slog.Logger,
	heartbeatInterval time.Duration,
	leaseTTL time.Duration,
) *ExecutionServer {
	return &ExecutionServer{
		manager:     manager,
		registry:    registry,
		logs:        NewLogStore(),
		logger:      logger,
		heartbeatMs: int32(heartbeatInterval.Milliseconds()),
		leaseTTLMs:  int32(leaseTTL.Milliseconds()),
	}
}

// LogStore returns the server's captured task log store.
func (s *ExecutionServer) LogStore() *LogStore {
	return s.logs
}

// SetAuthProvider attaches the bearer-token provider used by gRPC interceptors.
func (s *ExecutionServer) SetAuthProvider(auth extensions.AuthProvider) {
	s.auth = auth
}

func (s *ExecutionServer) authenticate(ctx context.Context) (context.Context, error) {
	if s.auth == nil {
		return nil, status.Error(codes.Unauthenticated, "authentication not configured")
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	values := md.Get("authorization")
	if len(values) == 0 || strings.TrimSpace(values[0]) == "" {
		return nil, status.Error(codes.Unauthenticated, "missing authorization token")
	}
	token := strings.TrimSpace(values[0])
	if len(token) > len("bearer ") && strings.EqualFold(token[:len("bearer ")], "bearer ") {
		token = strings.TrimSpace(token[len("bearer "):])
	}
	principal, ok := s.auth.Authenticate(token)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "invalid authorization token")
	}
	return context.WithValue(ctx, principalContextKey{}, principal), nil
}

func (s *ExecutionServer) unaryAuthInterceptor(
	ctx context.Context,
	req any,
	_ *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	authCtx, err := s.authenticate(ctx)
	if err != nil {
		return nil, err
	}
	return handler(authCtx, req)
}

type authenticatedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *authenticatedStream) Context() context.Context {
	return s.ctx
}

func (s *ExecutionServer) streamAuthInterceptor(
	_ any,
	stream grpc.ServerStream,
	_ *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	authCtx, err := s.authenticate(stream.Context())
	if err != nil {
		return err
	}
	return handler(s, &authenticatedStream{ServerStream: stream, ctx: authCtx})
}

// NewGRPCServer builds a configured *grpc.Server with the JSON codec and ExecutionService.
func NewGRPCServer(execSrv *ExecutionServer) *grpc.Server {
	srv := grpc.NewServer(
		grpc.ForceServerCodec(JSONCodec{}),
		grpc.UnaryInterceptor(execSrv.unaryAuthInterceptor),
		grpc.StreamInterceptor(execSrv.streamAuthInterceptor),
	)
	srv.RegisterService(&executionServiceDesc, execSrv)
	return srv
}

func (s *ExecutionServer) RegisterWorker(
	ctx context.Context,
	req *WorkerRegistrationRequest,
) (*WorkerRegistrationResponse, error) {
	if _, err := s.authenticate(ctx); err != nil {
		return nil, err
	}
	if req.WorkerID == "" {
		return &WorkerRegistrationResponse{Accepted: false, RejectReason: "worker_id is required"}, nil
	}
	s.registry.Register(&scheduler.WorkerSession{
		WorkerID:      req.WorkerID,
		Hostname:      req.Hostname,
		TotalCPUCores: req.TotalCPUCores,
		TotalMemoryMB: req.TotalMemoryMB,
		GPUAvailable:  req.GPUAvailable,
	})
	if s.logger != nil {
		s.logger.Info("worker registered", slog.String("worker_id", req.WorkerID), slog.Int("cpu", int(req.TotalCPUCores)))
	}
	return &WorkerRegistrationResponse{
		Accepted:            true,
		HeartbeatIntervalMs: s.heartbeatMs,
		LeaseTTLMs:          s.leaseTTLMs,
	}, nil
}

func (s *ExecutionServer) EstablishSession(stream grpc.ServerStream) error {
	ctx, err := s.authenticate(stream.Context())
	if err != nil {
		return err
	}
	var sendMu sync.Mutex
	var boundWorkerID string

	sendMsg := func(msg CoordinatorMessageEnvelope) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.SendMsg(&msg)
	}

	defer func() {
		if boundWorkerID != "" {
			orphaned := s.registry.Unregister(boundWorkerID)
			for _, lease := range orphaned {
				if err := s.manager.HandlePreemptedLease(context.Background(), lease); err != nil && s.logger != nil {
					s.logger.Warn("failed to preempt orphaned lease",
						slog.String("task_id", lease.TaskID),
						slog.String("err", err.Error()))
				}
			}
			if s.logger != nil {
				s.logger.Info("worker session closed", slog.String("worker_id", boundWorkerID))
			}
		}
	}()

	for {
		var msg WorkerMessageEnvelope
		if err := stream.RecvMsg(&msg); err != nil {
			if err == io.EOF {
				return nil
			}
			return status.Errorf(codes.Internal, "recv worker message: %v", err)
		}

		if msg.WorkerID != "" && boundWorkerID == "" {
			boundWorkerID = msg.WorkerID
			s.registry.Register(&scheduler.WorkerSession{
				WorkerID:      boundWorkerID,
				TotalCPUCores: 4,
				TotalMemoryMB: 8192,
				PushAssignment: func(assign scheduler.TaskAssignment) error {
					return sendMsg(CoordinatorMessageEnvelope{Lease: &assign})
				},
				PushCancellation: func(order scheduler.TaskCancellationOrder) error {
					return sendMsg(CoordinatorMessageEnvelope{Cancel: &order})
				},
			})
			s.manager.TriggerDispatch()
		}

		if msg.Heartbeat != nil && boundWorkerID != "" {
			s.registry.RenewHeartbeat(
				boundWorkerID,
				msg.Heartbeat.AvailableCPUCores,
				msg.Heartbeat.AvailableMemoryMB,
			)
			if err := sendMsg(CoordinatorMessageEnvelope{
				HeartbeatAck: &HeartbeatAckPayload{ServerTimeUnixMs: time.Now().UnixMilli()},
			}); err != nil {
				return fmt.Errorf("send heartbeat ack: %w", err)
			}
		}

		if msg.Completion != nil {
			if err := s.manager.HandleTaskReport(ctx, msg.Completion); err != nil && s.logger != nil {
				s.logger.Warn("task report failed", slog.String("task_id", msg.Completion.TaskID), slog.String("err", err.Error()))
			}
		}
	}
}

// StreamTaskLogs receives client-streamed TaskLogChunk messages from workers.
func (s *ExecutionServer) StreamTaskLogs(stream grpc.ServerStream) error {
	if _, err := s.authenticate(stream.Context()); err != nil {
		return err
	}
	var count uint64
	for {
		var chunk TaskLogChunk
		if err := stream.RecvMsg(&chunk); err != nil {
			if err == io.EOF {
				return stream.SendMsg(&LogStreamAck{ReceivedChunks: count})
			}
			return status.Errorf(codes.Internal, "recv task log chunk: %v", err)
		}
		if s.logs != nil {
			s.logs.Append(&chunk)
		}
		count++
	}
}

var executionServiceDesc = grpc.ServiceDesc{
	ServiceName: "flowforge.v1.ExecutionService",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "RegisterWorker",
			Handler: func(srv any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				req := new(WorkerRegistrationRequest)
				if err := dec(req); err != nil {
					return nil, err
				}
				server, ok := srv.(*ExecutionServer)
				if !ok {
					return nil, status.Error(codes.Internal, "unexpected execution server type")
				}
				return server.RegisterWorker(ctx, req)
			},
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName: "EstablishSession",
			Handler: func(srv any, stream grpc.ServerStream) error {
				server, ok := srv.(*ExecutionServer)
				if !ok {
					return status.Error(codes.Internal, "unexpected execution server type")
				}
				return server.EstablishSession(stream)
			},
			ServerStreams: true,
			ClientStreams: true,
		},
		{
			StreamName: "StreamTaskLogs",
			Handler: func(srv any, stream grpc.ServerStream) error {
				server, ok := srv.(*ExecutionServer)
				if !ok {
					return status.Error(codes.Internal, "unexpected execution server type")
				}
				return server.StreamTaskLogs(stream)
			},
			ServerStreams: false,
			ClientStreams: true,
		},
	},
	Metadata: "flowforge/v1/engine.proto",
}
