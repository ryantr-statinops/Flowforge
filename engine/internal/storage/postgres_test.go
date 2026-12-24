package storage

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestNewPostgresRepositoryValidation(t *testing.T) {
	if _, err := NewPostgresRepository(context.Background(), ""); err == nil {
		t.Fatal("expected error for empty postgres dsn")
	}
}

func TestNewPostgresRepositoryUnreachable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dsn := "postgres://flowforge:flowforge_password@localhost:1/flowforge?sslmode=disable&connect_timeout=1"
	if _, err := NewPostgresRepository(ctx, dsn); err == nil {
		t.Fatal("expected ping error for unreachable postgres")
	}
}

func TestPostgresRepositoryCloseNilPool(t *testing.T) {
	repo := &PostgresRepository{}
	repo.Close() // must not panic with a nil pool
}

func TestPostgresRepositoryIntegration(t *testing.T) {
	dsn := os.Getenv("FLOWFORGE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("FLOWFORGE_TEST_POSTGRES_DSN not set")
	}

	ctx := context.Background()
	repo, err := NewPostgresRepository(ctx, dsn)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer repo.Close()

	// The test database is dedicated: start from a clean slate so repeated
	// local runs against the same PostgreSQL stay deterministic.
	if _, err := repo.pool.Exec(ctx, `DELETE FROM task_checkpoints`); err != nil {
		t.Fatalf("clean checkpoints: %v", err)
	}
	if _, err := repo.pool.Exec(ctx, `DELETE FROM workflows`); err != nil {
		t.Fatalf("clean workflows: %v", err)
	}

	wfID := "wf_pg_test_" + time.Now().Format("150405.000000000")
	if err := repo.SaveWorkflow(ctx, &WorkflowRecord{
		WorkflowID:  wfID,
		Name:        "pg_test",
		Version:     "1.0.0",
		Status:      "RUNNING",
		RawSpecJSON: "{}",
		CreatedAt:   time.Now().UTC(),
	}); err != nil {
		t.Fatalf("save workflow: %v", err)
	}

	if err := repo.SaveTaskCheckpoint(ctx, &TaskCheckpoint{
		WorkflowID:      wfID,
		TaskID:          "t1",
		Status:          "SUCCESS",
		Attempts:        1,
		OutputArtifacts: map[string]string{"out": "ok"},
	}); err != nil {
		t.Fatalf("save checkpoint: %v", err)
	}

	wfs, cps, err := repo.LoadAllWorkflows(ctx)
	if err != nil {
		t.Fatalf("load workflows: %v", err)
	}
	if len(wfs) == 0 || len(cps[wfID]) != 1 {
		t.Fatalf("expected persisted workflow and checkpoint, got wfs=%d cps=%d", len(wfs), len(cps[wfID]))
	}

	// Status transition plus checkpoint upsert (same primary key).
	finishedAt := time.Now().UTC()
	if err := repo.UpdateWorkflowStatus(ctx, wfID, "COMPLETED", &finishedAt); err != nil {
		t.Fatalf("update workflow status: %v", err)
	}
	if err := repo.SaveTaskCheckpoint(ctx, &TaskCheckpoint{
		WorkflowID:      wfID,
		TaskID:          "t1",
		Status:          "COMPLETED",
		Attempts:        3,
		OutputArtifacts: map[string]string{"out": "ok2"},
	}); err != nil {
		t.Fatalf("upsert checkpoint: %v", err)
	}
	if err := repo.EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure schema idempotent: %v", err)
	}

	wfs, cps, err = repo.LoadAllWorkflows(ctx)
	if err != nil {
		t.Fatalf("reload workflows: %v", err)
	}
	found := false
	for _, wf := range wfs {
		if wf.WorkflowID == wfID {
			found = true
			if wf.Status != "COMPLETED" || wf.FinishedAt == nil {
				t.Fatalf("expected COMPLETED with finished_at, got %+v", wf)
			}
		}
	}
	if !found {
		t.Fatalf("workflow %s missing after reload", wfID)
	}
	if len(cps[wfID]) != 1 || cps[wfID][0].Attempts != 3 || cps[wfID][0].OutputArtifacts["out"] != "ok2" {
		t.Fatalf("expected upserted checkpoint attempts=3, got %+v", cps[wfID])
	}

	// Corrupt artifacts JSON must surface as a load error, not a silent skip.
	if _, err := repo.pool.Exec(ctx, `INSERT INTO task_checkpoints
		(workflow_id, task_id, status, merkle_hash, attempts, error_message, output_artifacts_json)
		VALUES ($1, 't_bad', 'COMPLETED', '', 1, '', 'not-json')
		ON CONFLICT (workflow_id, task_id) DO UPDATE SET output_artifacts_json = EXCLUDED.output_artifacts_json`, wfID); err != nil {
		t.Fatalf("insert corrupt checkpoint: %v", err)
	}
	if _, _, err := repo.LoadAllWorkflows(ctx); err == nil {
		t.Fatal("expected error loading corrupt checkpoint artifacts")
	}

	// After closing the pool every operation must fail wrapped, not panic.
	repo.Close()
	if err := repo.SaveWorkflow(ctx, &WorkflowRecord{WorkflowID: wfID}); err == nil {
		t.Fatal("expected save error on closed pool")
	}
	if err := repo.UpdateWorkflowStatus(ctx, wfID, "FAILED", nil); err == nil {
		t.Fatal("expected update error on closed pool")
	}
	if err := repo.SaveTaskCheckpoint(ctx, &TaskCheckpoint{WorkflowID: wfID, TaskID: "t1"}); err == nil {
		t.Fatal("expected checkpoint error on closed pool")
	}
	if _, _, err := repo.LoadAllWorkflows(ctx); err == nil {
		t.Fatal("expected load error on closed pool")
	}
}
