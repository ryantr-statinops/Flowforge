package storage

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFileWALStoreRoundTripAndReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "wal.jsonl")
	store, err := NewFileWALStore(path)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	ctx := context.Background()
	created := time.Now().UTC().Truncate(time.Second)
	finished := created.Add(time.Minute)

	for _, rec := range []*WorkflowRecord{
		{WorkflowID: "wf_a", Name: "a", Version: "1", Status: "RUNNING", RawSpecJSON: `{"name":"a"}`, CreatedAt: created},
		{WorkflowID: "wf_b", Name: "b", Version: "1", Status: "RUNNING", RawSpecJSON: `{"name":"b"}`, CreatedAt: created},
	} {
		if err := store.SaveWorkflow(ctx, rec); err != nil {
			t.Fatalf("save workflow %s: %v", rec.WorkflowID, err)
		}
	}
	// Duplicate save of the same workflow must not duplicate the replay order.
	if err := store.SaveWorkflow(ctx, &WorkflowRecord{
		WorkflowID: "wf_a", Name: "a2", Version: "2", Status: "RUNNING", RawSpecJSON: `{"name":"a2"}`, CreatedAt: created,
	}); err != nil {
		t.Fatalf("re-save workflow: %v", err)
	}
	if err := store.UpdateWorkflowStatus(ctx, "wf_b", "COMPLETED", &finished); err != nil {
		t.Fatalf("update status: %v", err)
	}
	// Status update for an unknown workflow is recorded but has no replay effect.
	if err := store.UpdateWorkflowStatus(ctx, "wf_ghost", "FAILED", &finished); err != nil {
		t.Fatalf("update ghost status: %v", err)
	}
	for _, cp := range []*TaskCheckpoint{
		{WorkflowID: "wf_a", TaskID: "t1", Status: "RUNNING", Attempts: 1},
		{WorkflowID: "wf_a", TaskID: "t1", Status: "COMPLETED", Attempts: 2, OutputArtifacts: map[string]string{"out": "ok"}},
		{WorkflowID: "wf_a", TaskID: "t2", Status: "FAILED", Attempts: 1, ErrorMessage: "boom"},
		{WorkflowID: "wf_ghost", TaskID: "t9", Status: "COMPLETED", Attempts: 1},
	} {
		if err := store.SaveTaskCheckpoint(ctx, cp); err != nil {
			t.Fatalf("save checkpoint %s/%s: %v", cp.WorkflowID, cp.TaskID, err)
		}
	}

	workflows, checkpoints, err := store.LoadAllWorkflows(ctx)
	if err != nil {
		t.Fatalf("load all: %v", err)
	}
	if len(workflows) != 2 || workflows[0].WorkflowID != "wf_a" || workflows[0].Name != "a2" || workflows[1].WorkflowID != "wf_b" {
		t.Fatalf("unexpected replayed workflows: %+v", workflows)
	}
	if workflows[1].Status != "COMPLETED" || workflows[1].FinishedAt == nil {
		t.Fatalf("expected wf_b COMPLETED with finished_at, got %+v", workflows[1])
	}
	cps := checkpoints["wf_a"]
	if len(cps) != 2 {
		t.Fatalf("expected latest-wins checkpoints for wf_a (2 tasks), got %d: %+v", len(cps), cps)
	}
	for _, cp := range cps {
		if cp.TaskID == "t1" && (cp.Status != "COMPLETED" || cp.Attempts != 2 || cp.OutputArtifacts["out"] != "ok") {
			t.Fatalf("expected latest t1 checkpoint to win, got %+v", cp)
		}
	}
	if _, ghost := checkpoints["wf_ghost"]; ghost {
		t.Fatal("checkpoints for workflows outside the WAL order must not be replayed")
	}
}

func TestFileWALStoreLoadMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gone.jsonl")
	store, err := NewFileWALStore(path)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove wal: %v", err)
	}
	workflows, checkpoints, err := store.LoadAllWorkflows(context.Background())
	if err != nil {
		t.Fatalf("load missing wal: %v", err)
	}
	if len(workflows) != 0 || len(checkpoints) != 0 {
		t.Fatalf("expected empty replay for missing wal, got %d workflows", len(workflows))
	}
}

func TestFileWALStoreLoadSkipsCorruptAndUnknownEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.jsonl")
	store, err := NewFileWALStore(path)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	ctx := context.Background()
	if err := store.SaveWorkflow(ctx, &WorkflowRecord{
		WorkflowID: "wf_ok", Name: "ok", Version: "1", Status: "RUNNING", RawSpecJSON: `{}`, CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save workflow: %v", err)
	}
	raw, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open raw wal: %v", err)
	}
	for _, line := range []string{"", "this is not json", `{"kind":"mystery"}`, `{"kind":"workflow"}`, `{"kind":"task"}`} {
		if _, err := raw.WriteString(line + "\n"); err != nil {
			t.Fatalf("write corrupt line: %v", err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close raw wal: %v", err)
	}

	workflows, _, err := store.LoadAllWorkflows(ctx)
	if err != nil {
		t.Fatalf("load with corrupt lines: %v", err)
	}
	if len(workflows) != 1 || workflows[0].WorkflowID != "wf_ok" {
		t.Fatalf("expected only wf_ok to replay past corrupt lines, got %+v", workflows)
	}
}

func TestFileWALStoreErrors(t *testing.T) {
	// Constructor: parent path component is a regular file.
	blocker := filepath.Join(t.TempDir(), "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatalf("write blocker: %v", err)
	}
	if _, err := NewFileWALStore(filepath.Join(blocker, "wal.jsonl")); err == nil {
		t.Fatal("expected constructor error when WAL dir cannot be created")
	}

	// Append: the WAL path has been replaced by a directory.
	dirPath := filepath.Join(t.TempDir(), "wal-is-dir.jsonl")
	store, err := NewFileWALStore(dirPath)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	if err := os.Remove(dirPath); err != nil {
		t.Fatalf("remove wal file: %v", err)
	}
	if err := os.Mkdir(dirPath, 0o755); err != nil {
		t.Fatalf("mkdir wal path: %v", err)
	}
	if err := store.SaveWorkflow(context.Background(), &WorkflowRecord{WorkflowID: "wf_x"}); err == nil {
		t.Fatal("expected append error when WAL path is a directory")
	}

	// Replay: reading a directory surfaces a scanner error.
	if _, _, err := store.LoadAllWorkflows(context.Background()); err == nil {
		t.Fatal("expected replay error when WAL path is a directory")
	}
}

func TestFileWALStoreOversizedLineFailsReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "big.jsonl")
	store, err := NewFileWALStore(path)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	huge := strings.Repeat("x", 5*1024*1024)
	if err := os.WriteFile(path, []byte(huge+"\n"), 0o644); err != nil {
		t.Fatalf("write huge wal: %v", err)
	}
	if _, _, err := store.LoadAllWorkflows(context.Background()); err == nil {
		t.Fatal("expected scanner error for line exceeding the 4MB WAL buffer")
	}
}
