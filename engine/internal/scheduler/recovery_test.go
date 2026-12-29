package scheduler

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/storage"
)

func TestManagerCrashRecoveryFromWAL(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "test.wal.jsonl")
	repo1, err := storage.NewFileWALStore(walPath)
	if err != nil {
		t.Fatalf("open wal 1: %v", err)
	}

	reg1 := NewRegistry(15 * time.Second)
	mgr1 := NewManager(reg1, nil, nil)
	mgr1.SetRepository(repo1)

	assigned1 := make(chan TaskAssignment, 4)
	reg1.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(a TaskAssignment) error { assigned1 <- a; return nil },
	})

	ctx1, cancel1 := context.WithCancel(context.Background())
	go mgr1.RunLoop(ctx1)

	wfID, err := mgr1.SubmitWorkflow(ctx1, &WorkflowSubmission{
		WorkflowID: "wf_recover_1",
		Name:       "recovery_demo",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{TaskID: "ingest", Entrypoint: "m:ingest", Params: json.RawMessage(`{}`)},
			{TaskID: "calc", Entrypoint: "m:calc", Dependencies: []string{"ingest"}, Params: json.RawMessage(`{}`)},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}

	first := <-assigned1
	if err := mgr1.HandleTaskReport(ctx1, &TaskReport{
		LeaseID:         first.LeaseID,
		TaskID:          "ingest",
		Status:          "SUCCESS",
		OutputArtifacts: map[string]string{"parquet": "sha256_ingest"},
	}); err != nil {
		t.Fatalf("report ingest error: %v", err)
	}
	// Simulate abrupt coordinator crash before 'calc' finishes.
	cancel1()

	// Boot fresh Coordinator instance against the same WAL file.
	repo2, err := storage.NewFileWALStore(walPath)
	if err != nil {
		t.Fatalf("open wal 2: %v", err)
	}
	reg2 := NewRegistry(15 * time.Second)
	mgr2 := NewManager(reg2, nil, nil)
	mgr2.SetRepository(repo2)

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	recovered, err := mgr2.Recover(ctx2)
	if err != nil || recovered != 1 {
		t.Fatalf("expected 1 recovered workflow, got %d (err=%v)", recovered, err)
	}

	assigned2 := make(chan TaskAssignment, 4)
	reg2.Register(&WorkerSession{
		WorkerID:       "w2",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(a TaskAssignment) error { assigned2 <- a; return nil },
	})
	go mgr2.RunLoop(ctx2)
	mgr2.TriggerDispatch()

	second := <-assigned2
	if second.TaskID != "calc" {
		t.Fatalf("expected recovered workflow to dispatch calc, got %q", second.TaskID)
	}
	if err := mgr2.HandleTaskReport(ctx2, &TaskReport{
		LeaseID: second.LeaseID,
		TaskID:  "calc",
		Status:  "SUCCESS",
	}); err != nil {
		t.Fatalf("report calc error: %v", err)
	}

	snap, ok := mgr2.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected COMPLETED after recovery, got %+v (ok=%v)", snap, ok)
	}
}

func TestManagerRecoverKeepsTerminalWorkflowsNonActive(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "test-terminal.wal.jsonl")
	repo1, err := storage.NewFileWALStore(walPath)
	if err != nil {
		t.Fatalf("open wal 1: %v", err)
	}
	reg1 := NewRegistry(15 * time.Second)
	mgr1 := NewManager(reg1, nil, nil)
	mgr1.SetRepository(repo1)
	assigned1 := make(chan TaskAssignment, 4)
	reg1.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(a TaskAssignment) error { assigned1 <- a; return nil },
	})
	ctx := context.Background()
	wfID, err := mgr1.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_terminal_recover",
		Name:       "terminal_recovery",
		Version:    "1.0.0",
		Tasks:      []TaskSubmission{{TaskID: "only", Entrypoint: "m:only", Params: json.RawMessage(`{}`)}},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}
	if dispatched := mgr1.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected 1 dispatch, got %d", dispatched)
	}
	first := <-assigned1
	if err := mgr1.HandleTaskReport(ctx, &TaskReport{
		LeaseID: first.LeaseID,
		TaskID:  "only",
		Status:  "SUCCESS",
	}); err != nil {
		t.Fatalf("report error: %v", err)
	}

	repo2, err := storage.NewFileWALStore(walPath)
	if err != nil {
		t.Fatalf("open wal 2: %v", err)
	}
	reg2 := NewRegistry(15 * time.Second)
	mgr2 := NewManager(reg2, nil, nil)
	mgr2.SetRepository(repo2)

	recovered, err := mgr2.Recover(ctx)
	if err != nil {
		t.Fatalf("recover error: %v", err)
	}
	if recovered != 0 {
		t.Fatalf("expected 0 active recovered workflows, got %d", recovered)
	}
	snap, ok := mgr2.GetWorkflow(wfID)
	if !ok {
		t.Fatal("expected terminal workflow to remain queryable after recovery")
	}
	if snap.Status != "COMPLETED" || len(snap.Tasks) != 1 || snap.Tasks[0].Status != "COMPLETED" {
		t.Fatalf("expected terminal COMPLETED snapshot, got %+v", snap)
	}
	if dispatched := mgr2.DispatchReady(ctx); dispatched != 0 {
		t.Fatalf("terminal workflow must not dispatch again, got %d dispatches", dispatched)
	}
}
