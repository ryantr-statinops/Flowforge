package extensions

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestTokenAuthProviderFailsClosedWithoutToken(t *testing.T) {
	provider := TokenAuthProvider{}
	if _, ok := provider.Authenticate(""); ok {
		t.Fatal("expected empty token to fail closed")
	}
	if _, ok := provider.Authenticate("anything"); ok {
		t.Fatal("expected arbitrary token to fail when no token is configured")
	}
}

func TestTokenAuthProviderAllowsExplicitLocalMode(t *testing.T) {
	provider := TokenAuthProvider{AllowUnauthenticated: true}
	principal, ok := provider.Authenticate("")
	if !ok || principal != "oss-local" {
		t.Fatalf("expected oss-local principal, got %q ok=%v", principal, ok)
	}
}

func TestTokenAuthProviderValidatesExpectedToken(t *testing.T) {
	provider := TokenAuthProvider{ExpectedToken: "secret-token"}
	if principal, ok := provider.Authenticate("secret-token"); !ok || principal != "token-user" {
		t.Fatalf("expected token-user principal, got %q ok=%v", principal, ok)
	}
	if _, ok := provider.Authenticate("wrong-token"); ok {
		t.Fatal("expected wrong token to be rejected")
	}
	if _, ok := provider.Authenticate(""); ok {
		t.Fatal("expected empty token to be rejected")
	}
}

func TestJSONAuditLoggerEmitsStructuredEvent(t *testing.T) {
	var buf bytes.Buffer
	logger := JSONAuditLogger{Logger: slog.New(slog.NewJSONHandler(&buf, nil))}
	logger.LogEvent(context.Background(), &AuditEvent{
		Timestamp:  time.Unix(1700000000, 0),
		EventType:  "WORKFLOW_SUBMITTED",
		WorkflowID: "wf_audit",
		TaskID:     "t1",
		Principal:  "token-user",
		Detail:     "demo",
	})
	out := buf.String()
	for _, want := range []string{`"msg":"audit_event"`, `"event_type":"WORKFLOW_SUBMITTED"`, `"workflow_id":"wf_audit"`, `"principal":"token-user"`} {
		if !strings.Contains(out, want) {
			t.Errorf("audit output missing %s: %s", want, out)
		}
	}
}

func TestJSONAuditLoggerNilLoggerIsNoOp(t *testing.T) {
	logger := JSONAuditLogger{}
	logger.LogEvent(context.Background(), &AuditEvent{EventType: "IGNORED"}) // must not panic
}
