package scheduler

import (
	"context"
	"testing"
	"time"
)

// dispatchOneTask registers a recording worker, submits a single-task
// workflow with the given timeout/retry settings, and returns the first
// assignment pushed to the worker.
func dispatchOneTask(
	t *testing.T,
	mgr *Manager,
	reg *Registry,
	workflowID string,
	timeoutSeconds int,
	maxAttempts int,
) (id string, first TaskAssignment, assigned chan TaskAssignment) {
	t.Helper()
	assigned = make(chan TaskAssignment, 4)
	reg.Register(&WorkerSession{
		WorkerID:      "w1",
		TotalCPUCores: 4,
		TotalMemoryMB: 4096,
		PushAssignment: func(a TaskAssignment) error {
			assigned <- a
			return nil
		},
	})
	ctx := context.Background()
	if _, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: workflowID,
		Name:       workflowID,
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{
				TaskID:         "t1",
				Entrypoint:     "m:t1",
				Resources:      ResourceSpec{CPUCores: 1, MemoryMB: 64},
				TimeoutSeconds: timeoutSeconds,
				RetryPolicy:    RetryPolicy{MaxAttempts: maxAttempts, BackoffInitialMs: 10},
			},
		},
	}); err != nil {
		t.Fatalf("submit workflow: %v", err)
	}
	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected 1 dispatch, got %d", dispatched)
	}
	select {
	case a := <-assigned:
		return workflowID, a, assigned
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first assignment")
		return "", TaskAssignment{}, assigned
	}
}

func TestManagerLeaseExpirySchedulesRetry(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	ctx := context.Background()
	wfID, first, assigned := dispatchOneTask(t, mgr, reg, "wf_lease_retry", 1, 3)

	// Expire the lease as the reaper would after the 1s task timeout.
	mgr.handleExpiredLeases(ctx, time.Now().Add(2*time.Second))

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "RUNNING" {
		t.Fatalf("expected workflow still running after expiry retry scheduling, got %+v (ok=%v)", snap, ok)
	}
	metrics := mgr.MetricsSnapshot()
	if metrics.LeasesExpired != 1 || metrics.TasksRetried != 1 {
		t.Fatalf("expected 1 expired lease and 1 scheduled retry, got %+v", metrics)
	}

	// Wait for the 10ms backoff timer to requeue the node, then redispatch.
	deadline := time.Now().Add(2 * time.Second)
	for {
		snap, _ = mgr.GetWorkflow(wfID)
		if len(snap.Tasks) == 1 && snap.Tasks[0].Status == "READY" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("task never became READY after retry backoff: %+v", snap)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected redispatch after retry, got %d", dispatched)
	}
	var second TaskAssignment
	select {
	case second = <-assigned:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retry assignment")
	}
	if second.LeaseID == first.LeaseID {
		t.Fatalf("expected a fresh lease for the retry, got %q again", second.LeaseID)
	}

	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID:  second.LeaseID,
		WorkerID: "w1",
		TaskID:   "t1",
		Status:   "SUCCESS",
	}); err != nil {
		t.Fatalf("retry success report: %v", err)
	}
	snap, ok = mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" || snap.Tasks[0].Attempts != 2 {
		t.Fatalf("expected completed workflow with 2 attempts, got %+v (ok=%v)", snap, ok)
	}
	if finished := mgr.MetricsSnapshot(); finished.TasksCompleted != 1 || finished.TasksDispatched != 2 {
		t.Fatalf("expected 1 completion and 2 dispatches, got %+v", finished)
	}
}

func TestManagerLateReportAfterTerminalExpiryIsIgnored(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	ctx := context.Background()
	wfID, first, _ := dispatchOneTask(t, mgr, reg, "wf_late_report", 1, 1)

	mgr.handleExpiredLeases(ctx, time.Now().Add(2*time.Second))

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "FAILED" || snap.Tasks[0].Status != "FAILED" || snap.Tasks[0].Attempts != 1 {
		t.Fatalf("expected terminally failed workflow after expiry, got %+v (ok=%v)", snap, ok)
	}

	// The worker finally reports SUCCESS for the expired lease. The report
	// must be ignored without error and must not resurrect the task.
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID:         first.LeaseID,
		WorkerID:        "w1",
		TaskID:          "t1",
		Status:          "SUCCESS",
		OutputArtifacts: map[string]string{"late": "result"},
	}); err != nil {
		t.Fatalf("late report after terminal expiry must be ignored, got error: %v", err)
	}

	snap, ok = mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "FAILED" || snap.Tasks[0].Status != "FAILED" || snap.Tasks[0].Attempts != 1 {
		t.Fatalf("late report changed terminal state: %+v (ok=%v)", snap, ok)
	}
	if metrics := mgr.MetricsSnapshot(); metrics.TasksCompleted != 0 || metrics.TasksFailed != 1 {
		t.Fatalf("expected 0 completions and 1 terminal failure, got %+v", metrics)
	}
}
