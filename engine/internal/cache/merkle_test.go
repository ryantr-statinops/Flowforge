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

func TestMerkleCacheDisabledPolicySkipsAccounting(t *testing.T) {
	c := NewMerkleCache()
	task := scheduler.TaskSubmission{
		TaskID:      "calc",
		ASTHash:     "ast_123",
		Params:      json.RawMessage(`{"window":20}`),
		CachePolicy: scheduler.CachePolicy{Enabled: false},
	}
	if _, hit := c.LookupAndMark(context.Background(), "wf1", &task, nil); hit {
		t.Fatal("disabled cache policy must never hit")
	}
	if hits, misses := c.Stats(); hits != 0 || misses != 0 {
		t.Fatalf("disabled cache policy must not affect stats, got hits=%d misses=%d", hits, misses)
	}
}

func TestMerkleCacheEntryCountAndClear(t *testing.T) {
	c := NewMerkleCache()
	if got := c.EntryCount(); got != 0 {
		t.Fatalf("expected empty cache, got %d entries", got)
	}
	if got := c.Clear(); got != 0 {
		t.Fatalf("clearing an empty cache must report 0, got %d", got)
	}

	mkTask := func(params string) scheduler.TaskSubmission {
		return scheduler.TaskSubmission{
			TaskID: "calc", ASTHash: "ast_123", Params: json.RawMessage(params),
			CachePolicy: scheduler.CachePolicy{Enabled: true},
		}
	}
	t1 := mkTask(`{"window":20}`)
	t2 := mkTask(`{"window":50}`)
	c.Record(&t1, nil, map[string]string{"r": "1"})
	c.Record(&t2, nil, map[string]string{"r": "2"})
	if got := c.EntryCount(); got != 2 {
		t.Fatalf("expected 2 entries after distinct records, got %d", got)
	}
	// Recording identical inputs again overwrites the same Merkle key.
	c.Record(&t1, nil, map[string]string{"r": "1b"})
	if got := c.EntryCount(); got != 2 {
		t.Fatalf("expected overwrite to keep 2 entries, got %d", got)
	}
	if _, hit := c.LookupAndMark(context.Background(), "wf", &t1, nil); !hit {
		t.Fatal("expected hit before clear")
	}

	if got := c.Clear(); got != 2 {
		t.Fatalf("expected Clear to report 2 cleared entries, got %d", got)
	}
	if got := c.EntryCount(); got != 0 {
		t.Fatalf("expected empty cache after Clear, got %d entries", got)
	}
	if hits, misses := c.Stats(); hits != 0 || misses != 0 {
		t.Fatalf("expected stats reset after Clear, got hits=%d misses=%d", hits, misses)
	}
	if _, hit := c.LookupAndMark(context.Background(), "wf", &t1, nil); hit {
		t.Fatal("cleared cache must miss")
	}
}
