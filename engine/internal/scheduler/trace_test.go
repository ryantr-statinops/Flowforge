package scheduler

import (
	"context"
	"strings"
	"testing"
)

func TestValidTraceID(t *testing.T) {
	valid := []string{"12345678", "abc-DEF_123.trace", strings.Repeat("a", 64)}
	for _, s := range valid {
		if !ValidTraceID(s) {
			t.Errorf("expected %q to be valid", s)
		}
	}
	invalid := []string{"", "short", strings.Repeat("a", 65), "has space in it", "new\nline-fake", "slash/nope1", "quote\"injected"}
	for _, s := range invalid {
		if ValidTraceID(s) {
			t.Errorf("expected %q to be invalid", s)
		}
	}
}

func TestGenerateTraceIDIsUUIDv4(t *testing.T) {
	id := GenerateTraceID()
	if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		t.Fatalf("expected UUID shape, got %q", id)
	}
	if id[14] != '4' {
		t.Fatalf("expected version 4 nibble, got %q", id)
	}
	if !ValidTraceID(id) {
		t.Fatalf("generated trace ID must pass validation: %q", id)
	}
	if other := GenerateTraceID(); other == id {
		t.Fatalf("expected unique trace IDs, got %q twice", id)
	}
}

func TestNormalizeTraceID(t *testing.T) {
	if got := NormalizeTraceID("caller-trace-1"); got != "caller-trace-1" {
		t.Fatalf("valid caller trace ID must be preserved, got %q", got)
	}
	for _, in := range []string{"", "x", "bad trace\ninput", strings.Repeat("z", 100)} {
		got := NormalizeTraceID(in)
		if !ValidTraceID(got) {
			t.Fatalf("NormalizeTraceID(%q) = %q, not a valid trace ID", in, got)
		}
	}
}

func TestTraceIDContextRoundTrip(t *testing.T) {
	ctx := WithTraceID(context.Background(), "ctx-trace-123")
	if got := TraceIDFromContext(ctx); got != "ctx-trace-123" {
		t.Fatalf("expected ctx-trace-123, got %q", got)
	}
	if got := TraceIDFromContext(context.Background()); got != "" {
		t.Fatalf("expected empty trace ID, got %q", got)
	}
}
