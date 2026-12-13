package cache

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/ryantr-statinops/Flowforge/engine/internal/scheduler"
)

func TestMerkleCacheHitAndMiss(t *testing.T) {
	c := NewMerkleCache()
	task := scheduler.TaskSubmission{
		TaskID:      "calc",
		ASTHash:     "ast_123",
		Params:      json.RawMessage(`{"window":20}`),
		CachePolicy: scheduler.CachePolicy{Enabled: true},
	}
	upstream := map[string]string{"ingest.out": "sha256_abc", "b.out": "sha256_xyz"}

	if _, hit := c.LookupAndMark(context.Background(), "wf1", &task, upstream); hit {
		t.Fatalf("expected initial cache miss")
	}

	c.Record(&task, upstream, map[string]string{"result": "sha256_res"})

	outputs, hit := c.LookupAndMark(context.Background(), "wf2", &task, upstream)
	if !hit || outputs["result"] != "sha256_res" {
		t.Fatalf("expected cache hit with sha256_res, got hit=%v outputs=%v", hit, outputs)
	}

	hits, misses := c.Stats()
	if hits != 1 || misses != 1 {
		t.Fatalf("expected 1 hit and 1 miss, got hits=%d misses=%d", hits, misses)
	}
}
