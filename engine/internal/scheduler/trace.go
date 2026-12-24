package scheduler

import (
	"context"
	"crypto/rand"
	"fmt"
	"strings"
	"time"
)

// TraceIDHeader is the HTTP header carrying a workflow trace ID.
const TraceIDHeader = "X-Trace-Id"

// TraceIDMetadataKey is the gRPC metadata key carrying a trace ID.
const TraceIDMetadataKey = "x-trace-id"

const (
	minTraceIDLength = 8
	maxTraceIDLength = 64
)

type traceIDContextKey struct{}

// ValidTraceID reports whether s is safe to propagate and log as a trace ID:
// 8-64 characters from [A-Za-z0-9._-]. Anything else (empty, whitespace,
// control characters, oversized) is rejected so caller input can never inject
// log lines or unbounded label values.
func ValidTraceID(s string) bool {
	if len(s) < minTraceIDLength || len(s) > maxTraceIDLength {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '.' || r == '_' || r == '-':
		default:
			return false
		}
	}
	return true
}

// GenerateTraceID returns a random UUIDv4 trace ID.
func GenerateTraceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("trace-%d", time.Now().UnixNano())
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// NormalizeTraceID returns s unchanged when it is a valid trace ID, and a
// freshly generated UUIDv4 otherwise.
func NormalizeTraceID(s string) string {
	s = strings.TrimSpace(s)
	if ValidTraceID(s) {
		return s
	}
	return GenerateTraceID()
}

// traceIDForWorkflow returns the trace ID of a known workflow run, or "".
func (m *Manager) traceIDForWorkflow(workflowID string) string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if run, ok := m.runs[workflowID]; ok {
		return run.sub.TraceID
	}
	return ""
}

// WithTraceID returns a context carrying the trace ID.
func WithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceIDContextKey{}, NormalizeTraceID(traceID))
}

// TraceIDFromContext returns the trace ID carried by ctx, or "" if none.
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(traceIDContextKey{}).(string); ok {
		return v
	}
	return ""
}
