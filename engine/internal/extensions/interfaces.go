package extensions

import (
	"context"
	"crypto/subtle"
	"log/slog"
	"time"
)

// AuditEvent captures an execution or control-plane lifecycle event.
type AuditEvent struct {
	Timestamp  time.Time
	EventType  string
	WorkflowID string
	TaskID     string
	Principal  string
	Detail     string
}

// AuthProvider authenticates incoming API and worker requests.
type AuthProvider interface {
	Authenticate(token string) (principal string, ok bool)
}

// AuditLogger records control-plane and lineage audit events.
type AuditLogger interface {
	LogEvent(ctx context.Context, event *AuditEvent)
}

// TokenAuthProvider implements static bearer-token authentication for OSS deployments.
// When ExpectedToken is empty, all requests are permitted as "oss-local".
type TokenAuthProvider struct {
	ExpectedToken string
}

// Authenticate validates a bearer token in constant time.
func (p TokenAuthProvider) Authenticate(token string) (string, bool) {
	if p.ExpectedToken == "" {
		return "oss-local", true
	}
	if subtle.ConstantTimeCompare([]byte(token), []byte(p.ExpectedToken)) == 1 {
		return "token-user", true
	}
	return "", false
}

// JSONAuditLogger emits structured JSON audit events via slog.
type JSONAuditLogger struct {
	Logger *slog.Logger
}

// LogEvent logs an AuditEvent as structured JSON.
func (l JSONAuditLogger) LogEvent(ctx context.Context, event *AuditEvent) {
	if l.Logger == nil {
		return
	}
	l.Logger.InfoContext(
		ctx,
		"audit_event",
		slog.String("event_type", event.EventType),
		slog.String("workflow_id", event.WorkflowID),
		slog.String("task_id", event.TaskID),
		slog.String("principal", event.Principal),
		slog.String("detail", event.Detail),
	)
}
