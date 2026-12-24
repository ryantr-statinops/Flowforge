package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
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
	SessionToken        string `json:"session_token,omitempty"`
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

type workerRegistration struct {
	secret string
	active bool
}

// ExecutionServer implements the flowforge.v1.ExecutionService gRPC service.
type ExecutionServer struct {
	manager         *scheduler.Manager
	registry        *scheduler.Registry
	auth            extensions.AuthProvider
	logs            *LogStore
	logger          *slog.Logger
	registrations   map[string]*workerRegistration
	registrationsMu sync.Mutex
	heartbeatMs     int32
	leaseTTLMs      int32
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
		manager:       manager,
		registry:      registry,
		logs:          NewLogStore(),
		logger:        logger,
		registrations: make(map[string]*workerRegistration),
		heartbeatMs:   int32(heartbeatInterval.Milliseconds()),
		leaseTTLMs:    int32(leaseTTL.Milliseconds()),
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

func workerCredentials(ctx context.Context) (workerID, token string) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", ""
	}
	if values := md.Get("x-worker-id"); len(values) > 0 {
		workerID = strings.TrimSpace(values[0])
	}
	if values := md.Get("x-worker-token"); len(values) > 0 {
		token = strings.TrimSpace(values[0])
	}
	return workerID, token
}

func secretsEqual(a, b string) bool {
	aDigest := sha256.Sum256([]byte(a))
	bDigest := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(aDigest[:], bDigest[:]) == 1
}

func (s *ExecutionServer) validateWorkerCredentials(ctx context.Context) (string, error) {
	workerID, token := workerCredentials(ctx)
	if workerID == "" || token == "" {
		return "", status.Error(codes.Unauthenticated, "missing worker session credentials")
	}
	s.registrationsMu.Lock()
	defer s.registrationsMu.Unlock()
	registration, ok := s.registrations[workerID]
	if !ok || !secretsEqual(token, registration.secret) {
		return "", status.Error(codes.Unauthenticated, "invalid worker session credentials")
	}
	return workerID, nil
}

func (s *ExecutionServer) beginWorkerSession(
	ctx context.Context,
	pushAssignment func(scheduler.TaskAssignment) error,
	pushCancellation func(scheduler.TaskCancellationOrder) error,
) (workerID, token string, session *scheduler.WorkerSession, err error) {
	workerID, token = workerCredentials(ctx)
	if workerID == "" || token == "" {
		return "", "", nil, status.Error(codes.Unauthenticated, "missing worker session credentials")
	}

	s.registrationsMu.Lock()
	defer s.registrationsMu.Unlock()
	registration, ok := s.registrations[workerID]
	if !ok || !secretsEqual(token, registration.secret) {
		return "", "", nil, status.Error(codes.Unauthenticated, "invalid worker session credentials")
	}
	if registration.active {
		return "", "", nil, status.Error(codes.FailedPrecondition, "worker session already active")
	}
	var bound bool
	session, bound = s.registry.BindWorkerSession(workerID, pushAssignment, pushCancellation)
	if !bound {
		return "", "", nil, status.Error(codes.FailedPrecondition, "worker session is not registered or already bound")
	}
	registration.active = true
	return workerID, token, session, nil
}

func (s *ExecutionServer) endWorkerSession(workerID, token string, session *scheduler.WorkerSession) []*scheduler.Lease {
	s.registrationsMu.Lock()
	if registration, ok := s.registrations[workerID]; ok && secretsEqual(token, registration.secret) {
		registration.active = false
	}
	s.registrationsMu.Unlock()
	return s.registry.UnregisterSession(workerID, session)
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
	if req.TotalCPUCores <= 0 || req.TotalMemoryMB <= 0 {
		return &WorkerRegistrationResponse{Accepted: false, RejectReason: "worker capacity must be positive"}, nil
	}

	secretBytes := make([]byte, 32)
	if _, err := rand.Read(secretBytes); err != nil {
		return nil, status.Errorf(codes.Internal, "generate worker session token: %v", err)
	}
	sessionToken := hex.EncodeToString(secretBytes)

	s.registrationsMu.Lock()
	if existing, ok := s.registrations[req.WorkerID]; ok && existing.active {
		s.registrationsMu.Unlock()
		return &WorkerRegistrationResponse{Accepted: false, RejectReason: "worker session already active"}, nil
	}
	if s.registrations == nil {
		s.registrations = make(map[string]*workerRegistration)
	}
	s.registrations[req.WorkerID] = &workerRegistration{secret: sessionToken}
	s.registrationsMu.Unlock()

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
		SessionToken:        sessionToken,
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

	sendMsg := func(msg CoordinatorMessageEnvelope) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.SendMsg(&msg)
	}

	boundWorkerID, sessionToken, boundSession, err := s.beginWorkerSession(
		ctx,
		func(assign scheduler.TaskAssignment) error {
			return sendMsg(CoordinatorMessageEnvelope{Lease: &assign})
		},
		func(order scheduler.TaskCancellationOrder) error {
			return sendMsg(CoordinatorMessageEnvelope{Cancel: &order})
		},
	)
	if err != nil {
		return err
	}

	defer func() {
		orphaned := s.endWorkerSession(boundWorkerID, sessionToken, boundSession)
		for _, lease := range orphaned {
			if err := s.manager.HandlePreemptedLease(context.Background(), lease); err != nil && s.logger != nil {
				s.logger.Warn("failed to preempt orphaned lease",
					slog.String("task_id", lease.TaskID),
					slog.String("error", err.Error()))
			}
		}
		if s.logger != nil {
			s.logger.Info("worker session closed", slog.String("worker_id", boundWorkerID))
		}
	}()

	s.manager.TriggerDispatch()

	for {
		var msg WorkerMessageEnvelope
		if err := stream.RecvMsg(&msg); err != nil {
			if err == io.EOF {
				return nil
			}
			return status.Errorf(codes.Internal, "recv worker message: %v", err)
		}

		if msg.WorkerID != "" && msg.WorkerID != boundWorkerID {
			return status.Errorf(codes.PermissionDenied, "worker_id does not match authenticated session")
		}

		if msg.Heartbeat != nil {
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
			msg.Completion.WorkerID = boundWorkerID
			if !scheduler.ValidTraceID(msg.Completion.TraceID) {
				if lease, ok := s.registry.LeaseByID(msg.Completion.LeaseID); ok {
					msg.Completion.TraceID = lease.TraceID
				}
			}
			if err := s.manager.HandleTaskReport(ctx, msg.Completion); err != nil && s.logger != nil {
				s.logger.Warn("task report failed",
					slog.String("worker_id", boundWorkerID),
					slog.String("trace_id", msg.Completion.TraceID),
					slog.String("task_id", msg.Completion.TaskID),
					slog.String("error", err.Error()))
			}
		}
	}
}

func (s *ExecutionServer) validateLeaseOwnership(workerID, leaseID, workflowID, taskID string) error {
	if leaseID == "" {
		return status.Error(codes.InvalidArgument, "lease_id is required")
	}
	lease, ok := s.registry.LeaseByID(leaseID)
	if !ok {
		return status.Error(codes.PermissionDenied, "lease is not active")
	}
	if lease.WorkerID != workerID {
		return status.Error(codes.PermissionDenied, "lease is not owned by worker session")
	}
	if workflowID != "" && lease.WorkflowID != workflowID {
		return status.Error(codes.PermissionDenied, "lease workflow does not match")
	}
	if taskID != "" && lease.TaskID != taskID {
		return status.Error(codes.PermissionDenied, "lease task does not match")
	}
	return nil
}

// StreamTaskLogs receives client-streamed TaskLogChunk messages from workers.
func (s *ExecutionServer) StreamTaskLogs(stream grpc.ServerStream) error {
	ctx, err := s.authenticate(stream.Context())
	if err != nil {
		return err
	}
	workerID, err := s.validateWorkerCredentials(ctx)
	if err != nil {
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
		if err := s.validateLeaseOwnership(workerID, chunk.LeaseID, chunk.WorkflowID, chunk.TaskID); err != nil {
			return err
		}
		if !scheduler.ValidTraceID(chunk.TraceID) {
			if lease, ok := s.registry.LeaseByID(chunk.LeaseID); ok {
				chunk.TraceID = lease.TraceID
			}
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
