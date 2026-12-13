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

	wfID := "wf_pg_test_" + time.Now().Format("150405")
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
}
