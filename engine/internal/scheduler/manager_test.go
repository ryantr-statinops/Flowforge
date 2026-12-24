package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/storage"
)

func TestManagerSubmitDispatchAndComplete(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)

	assigned := make(chan TaskAssignment, 10)
	reg.Register(&WorkerSession{
		WorkerID:      "w1",
		TotalCPUCores: 4,
		TotalMemoryMB: 4096,
		PushAssignment: func(a TaskAssignment) error {
			assigned <- a
			return nil
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go mgr.RunLoop(ctx)

	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_test_1",
		Name:       "quant_test",
		Version:    "1.0.0",
		Metadata:   WorkflowMetadata{PartitionKey: "business_date=2026-12-01"},
		Tasks: []TaskSubmission{
			{TaskID: "ingest", Entrypoint: "m:ingest", Params: json.RawMessage(`{"ticker":"BTC"}`)},
			{TaskID: "calc", Entrypoint: "m:calc", Dependencies: []string{"ingest"}, Params: json.RawMessage(`{}`)},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}

	first := <-assigned
	if first.TaskID != "ingest" || first.PartitionKey != "business_date=2026-12-01" {
		t.Fatalf("unexpected first assignment: %+v", first)
	}

	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: first.LeaseID,
		TaskID:  "ingest",
		Status:  "SUCCESS",
	}); err != nil {
		t.Fatalf("handle report 1 error: %v", err)
	}

	second := <-assigned
	if second.TaskID != "calc" {
		t.Fatalf("expected calc second, got %+v", second)
	}

	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: second.LeaseID,
		TaskID:  "calc",
		Status:  "SUCCESS",
	}); err != nil {
		t.Fatalf("handle report 2 error: %v", err)
	}

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected COMPLETED workflow, got %+v (ok=%v)", snap, ok)
	}
}

func TestRegistryLeaseExpiration(t *testing.T) {
	reg := NewRegistry(10 * time.Millisecond)
	reg.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  2,
		TotalMemoryMB:  1024,
		PushAssignment: func(TaskAssignment) error { return nil },
	})

	lease := &Lease{LeaseID: "l1", WorkflowID: "wf1", TaskID: "t1"}
	if _, ok := reg.AcquireWorker(lease, ResourceSpec{CPUCores: 1, MemoryMB: 256}); !ok {
		t.Fatalf("expected worker acquisition to succeed")
	}

	time.Sleep(20 * time.Millisecond)
	expired := reg.ReapExpiredLeases(time.Now())
	if len(expired) != 1 || expired[0].LeaseID != "l1" {
		t.Fatalf("expected 1 expired lease, got %+v", expired)
	}
}

func TestManagerPreemptedRequeue(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)

	assigned := make(chan TaskAssignment, 4)
	reg.Register(&WorkerSession{
		WorkerID:      "w1",
		TotalCPUCores: 4,
		TotalMemoryMB: 4096,
		PushAssignment: func(a TaskAssignment) error {
			assigned <- a
			return nil
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go mgr.RunLoop(ctx)

	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_preempt_1",
		Name:       "preempt_demo",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{TaskID: "t1", Entrypoint: "m:t1", Resources: ResourceSpec{CPUCores: 1, MemoryMB: 64}},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}

	first := <-assigned
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: first.LeaseID,
		TaskID:  "t1",
		Status:  "PREEMPTED",
	}); err != nil {
		t.Fatalf("preempt report error: %v", err)
	}

	// Requeued task should be re-dispatched immediately.
	second := <-assigned
	if second.TaskID != "t1" || second.LeaseID == first.LeaseID {
		t.Fatalf("expected new lease for requeued t1, got %+v", second)
	}

	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: second.LeaseID,
		TaskID:  "t1",
		Status:  "SUCCESS",
	}); err != nil {
		t.Fatalf("success report error: %v", err)
	}

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected COMPLETED workflow, got %+v (ok=%v)", snap, ok)
	}
}

func TestManagerRequeuesTaskWhenWorkerAcquisitionFails(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	reg.Register(&WorkerSession{
		WorkerID:       "w-small",
		TotalCPUCores:  4,
		TotalMemoryMB:  128,
		PushAssignment: func(TaskAssignment) error { return nil },
	})

	ctx := context.Background()
	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_requeue_acquire",
		Name:       "requeue_acquire",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{TaskID: "t1", Entrypoint: "m:t1", Resources: ResourceSpec{CPUCores: 1, MemoryMB: 1024}},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}

	if dispatched := mgr.DispatchReady(ctx); dispatched != 0 {
		t.Fatalf("expected no dispatch with insufficient memory, got %d", dispatched)
	}
	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || len(snap.Tasks) != 1 || snap.Tasks[0].Status != "READY" {
		t.Fatalf("expected task to return to READY, got %+v (ok=%v)", snap, ok)
	}

	assigned := make(chan TaskAssignment, 1)
	reg.Register(&WorkerSession{
		WorkerID:       "w-big",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(a TaskAssignment) error { assigned <- a; return nil },
	})
	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected dispatch after registering a suitable worker, got %d", dispatched)
	}
	assignment := <-assigned
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: assignment.LeaseID,
		TaskID:  "t1",
		Status:  "SUCCESS",
	}); err != nil {
		t.Fatalf("handle success report error: %v", err)
	}

	snap, ok = mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected COMPLETED workflow, got %+v (ok=%v)", snap, ok)
	}
}

func TestManagerRequeuesTaskWhenAssignmentPushFails(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)

	pushes := 0
	assigned := make(chan TaskAssignment, 1)
	reg.Register(&WorkerSession{
		WorkerID:      "w1",
		TotalCPUCores: 4,
		TotalMemoryMB: 4096,
		PushAssignment: func(a TaskAssignment) error {
			pushes++
			if pushes == 1 {
				return errors.New("stream unavailable")
			}
			assigned <- a
			return nil
		},
	})

	ctx := context.Background()
	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_requeue_push",
		Name:       "requeue_push",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{TaskID: "t1", Entrypoint: "m:t1", Resources: ResourceSpec{CPUCores: 1, MemoryMB: 64}},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}

	if dispatched := mgr.DispatchReady(ctx); dispatched != 0 {
		t.Fatalf("expected no dispatch after the first push failure, got %d", dispatched)
	}
	if pushes != 1 {
		t.Fatalf("expected dispatch to stop after one failed push, got %d pushes", pushes)
	}
	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || len(snap.Tasks) != 1 || snap.Tasks[0].Status != "READY" || snap.Tasks[0].Attempts != 0 {
		t.Fatalf("expected task to return to READY without consuming an attempt, got %+v (ok=%v)", snap, ok)
	}

	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected task to be dispatched on the next pass, got %d", dispatched)
	}
	if pushes != 2 {
		t.Fatalf("expected one failed push and one successful push, got %d pushes", pushes)
	}
	assignment := <-assigned
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: assignment.LeaseID,
		TaskID:  "t1",
		Status:  "SUCCESS",
	}); err != nil {
		t.Fatalf("handle success report error: %v", err)
	}

	snap, ok = mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected COMPLETED workflow, got %+v (ok=%v)", snap, ok)
	}
}

func TestManagerFailedDispatchDoesNotStrandGPUOnlyTask(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	reg.Register(&WorkerSession{
		WorkerID:       "w-cpu-only",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		GPUAvailable:   false,
		PushAssignment: func(TaskAssignment) error { return nil },
	})

	ctx := context.Background()
	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_requeue_gpu",
		Name:       "requeue_gpu",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{
				TaskID:     "t1",
				Entrypoint: "m:t1",
				Resources:  ResourceSpec{CPUCores: 1, MemoryMB: 64, GPURequired: true},
			},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}

	if dispatched := mgr.DispatchReady(ctx); dispatched != 0 {
		t.Fatalf("expected no dispatch without a GPU worker, got %d", dispatched)
	}
	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || len(snap.Tasks) != 1 || snap.Tasks[0].Status != "READY" {
		t.Fatalf("expected GPU-only task to remain READY, got %+v (ok=%v)", snap, ok)
	}

	assigned := make(chan TaskAssignment, 1)
	reg.Register(&WorkerSession{
		WorkerID:       "w-gpu",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		GPUAvailable:   true,
		PushAssignment: func(a TaskAssignment) error { assigned <- a; return nil },
	})
	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected dispatch after registering a GPU worker, got %d", dispatched)
	}
	assignment := <-assigned
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: assignment.LeaseID,
		TaskID:  "t1",
		Status:  "SUCCESS",
	}); err != nil {
		t.Fatalf("handle success report error: %v", err)
	}

	snap, ok = mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected COMPLETED workflow, got %+v (ok=%v)", snap, ok)
	}
}

func dispatchSingleTask(
	t *testing.T,
	mgr *Manager,
	reg *Registry,
	assigned chan TaskAssignment,
	workflowID string,
) (string, TaskAssignment) {
	t.Helper()
	reg.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(a TaskAssignment) error { assigned <- a; return nil },
	})
	ctx := context.Background()
	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: workflowID,
		Name:       "ownership_test",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{TaskID: "t1", Entrypoint: "m:t1", Resources: ResourceSpec{CPUCores: 1, MemoryMB: 64}},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}
	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected one dispatch, got %d", dispatched)
	}
	return wfID, <-assigned
}

func TestManagerRejectsMismatchedTaskReport(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	assigned := make(chan TaskAssignment, 1)
	wfID, assignment := dispatchSingleTask(t, mgr, reg, assigned, "wf_report_mismatch")
	ctx := context.Background()

	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: assignment.LeaseID,
		TaskID:  "other",
		Status:  "SUCCESS",
	}); !errors.Is(err, ErrLeaseMismatch) {
		t.Fatalf("expected task mismatch, got %v", err)
	}
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID:  assignment.LeaseID,
		WorkerID: "w-other",
		TaskID:   "t1",
		Status:   "SUCCESS",
	}); !errors.Is(err, ErrLeaseMismatch) {
		t.Fatalf("expected worker mismatch, got %v", err)
	}

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Tasks[0].Status != "RUNNING" {
		t.Fatalf("expected task to remain RUNNING after mismatched reports, got %+v", snap)
	}
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID:  assignment.LeaseID,
		WorkerID: "w1",
		TaskID:   "t1",
		Status:   "SUCCESS",
	}); err != nil {
		t.Fatalf("expected correct report to succeed, got %v", err)
	}
}

func TestManagerRejectsUnknownLeaseForRunningTask(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	assigned := make(chan TaskAssignment, 1)
	wfID, assignment := dispatchSingleTask(t, mgr, reg, assigned, "wf_report_unknown_lease")
	ctx := context.Background()

	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: "lease_missing",
		TaskID:  "t1",
		Status:  "SUCCESS",
	}); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("expected unknown lease error, got %v", err)
	}
	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Tasks[0].Status != "RUNNING" {
		t.Fatalf("expected task to remain RUNNING, got %+v", snap)
	}

	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: assignment.LeaseID,
		TaskID:  "t1",
		Status:  "SUCCESS",
	}); err != nil {
		t.Fatalf("expected correct report to succeed, got %v", err)
	}
}

func TestManagerIgnoresDuplicateAndLateTaskReports(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	assigned := make(chan TaskAssignment, 1)
	wfID, assignment := dispatchSingleTask(t, mgr, reg, assigned, "wf_report_duplicate")
	ctx := context.Background()
	report := &TaskReport{
		LeaseID:  assignment.LeaseID,
		WorkerID: "w1",
		TaskID:   "t1",
		Status:   "SUCCESS",
	}
	if err := mgr.HandleTaskReport(ctx, report); err != nil {
		t.Fatalf("first report error: %v", err)
	}
	if err := mgr.HandleTaskReport(ctx, report); err != nil {
		t.Fatalf("duplicate report should be ignored, got %v", err)
	}
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID:  assignment.LeaseID,
		WorkerID: "w1",
		TaskID:   "t1",
		Status:   "FAILED",
	}); err != nil {
		t.Fatalf("late failed report should be ignored, got %v", err)
	}

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" || snap.Tasks[0].Status != "COMPLETED" || snap.Tasks[0].Attempts != 1 {
		t.Fatalf("unexpected snapshot after duplicate reports: %+v (ok=%v)", snap, ok)
	}
}

func receiveAssignment(t *testing.T, assigned <-chan TaskAssignment) TaskAssignment {
	t.Helper()
	select {
	case assignment := <-assigned:
		return assignment
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for task assignment")
		return TaskAssignment{}
	}
}

func TestRetryBackoffIsBounded(t *testing.T) {
	policy := RetryPolicy{MaxAttempts: 5, BackoffInitialMs: 100, BackoffMultiplier: 2}
	cases := []struct {
		attempts int
		want     time.Duration
	}{
		{attempts: 1, want: 100 * time.Millisecond},
		{attempts: 2, want: 200 * time.Millisecond},
		{attempts: 3, want: 400 * time.Millisecond},
		{attempts: 10, want: 30 * time.Second},
	}
	for _, tc := range cases {
		if got := retryBackoff(policy, tc.attempts); got != tc.want {
			t.Fatalf("attempts=%d: expected %s, got %s", tc.attempts, tc.want, got)
		}
	}
}

func TestManagerRetriesFailedTaskUntilSuccess(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	assigned := make(chan TaskAssignment, 4)
	reg.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(a TaskAssignment) error { assigned <- a; return nil },
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go mgr.RunLoop(ctx)

	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID:       "wf_retry_success",
		Name:             "retry_success",
		Version:          "1.0.0",
		ConcurrencyLimit: 1,
		Tasks: []TaskSubmission{
			{
				TaskID:      "t1",
				Entrypoint:  "m:t1",
				Resources:   ResourceSpec{CPUCores: 1, MemoryMB: 64},
				RetryPolicy: RetryPolicy{MaxAttempts: 3, BackoffInitialMs: 1, BackoffMultiplier: 1},
			},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}

	for attempt := 1; attempt <= 2; attempt++ {
		assignment := receiveAssignment(t, assigned)
		if err := mgr.HandleTaskReport(ctx, &TaskReport{
			LeaseID:      assignment.LeaseID,
			WorkerID:     "w1",
			TaskID:       "t1",
			Status:       "FAILED",
			ErrorMessage: "transient failure",
		}); err != nil {
			t.Fatalf("attempt %d failure report error: %v", attempt, err)
		}
	}

	assignment := receiveAssignment(t, assigned)
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID:  assignment.LeaseID,
		WorkerID: "w1",
		TaskID:   "t1",
		Status:   "SUCCESS",
	}); err != nil {
		t.Fatalf("success report error: %v", err)
	}

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" || snap.Tasks[0].Attempts != 3 {
		t.Fatalf("expected completed workflow after 3 attempts, got %+v (ok=%v)", snap, ok)
	}
}

func TestManagerDoesNotRetryQualityGate(t *testing.T) {
	ctx := context.Background()
	reg2 := NewRegistry(15 * time.Second)
	mgr2 := NewManager(reg2, nil, nil)
	assigned2 := make(chan TaskAssignment, 1)
	reg2.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(a TaskAssignment) error { assigned2 <- a; return nil },
	})
	gateWF, err := mgr2.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_gate_no_retry_2",
		Name:       "gate_no_retry",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{
				TaskID:        "gate",
				Entrypoint:    "m:gate",
				IsQualityGate: true,
				RetryPolicy:   RetryPolicy{MaxAttempts: 3, BackoffInitialMs: 1, BackoffMultiplier: 1},
			},
		},
	})
	if err != nil {
		t.Fatalf("submit gate workflow error: %v", err)
	}
	if dispatched := mgr2.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected gate dispatch, got %d", dispatched)
	}
	gateAssignment := <-assigned2
	if err := mgr2.HandleTaskReport(ctx, &TaskReport{
		LeaseID:      gateAssignment.LeaseID,
		WorkerID:     "w1",
		TaskID:       "gate",
		Status:       "FAILED",
		ErrorMessage: "gate failed",
	}); err != nil {
		t.Fatalf("gate failure report error: %v", err)
	}
	snap, ok := mgr2.GetWorkflow(gateWF)
	if !ok || snap.Status != "FAILED" || snap.Tasks[0].Status != "FAILED" || snap.Tasks[0].Attempts != 1 {
		t.Fatalf("expected one-attempt failed gate, got %+v (ok=%v)", snap, ok)
	}
}

func TestManagerTaskTimeoutExpiresLease(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	session := &WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(TaskAssignment) error { return nil },
	}
	reg.Register(session)
	ctx := context.Background()
	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_task_timeout",
		Name:       "task_timeout",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{
				TaskID:         "t1",
				Entrypoint:     "m:t1",
				Resources:      ResourceSpec{CPUCores: 1, MemoryMB: 64},
				TimeoutSeconds: 1,
				RetryPolicy:    RetryPolicy{MaxAttempts: 1},
			},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}
	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected dispatch, got %d", dispatched)
	}

	mgr.handleExpiredLeases(ctx, time.Now().Add(2*time.Second))

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "FAILED" || snap.Tasks[0].Status != "FAILED" || snap.Tasks[0].ErrorMessage != "task timed out" {
		t.Fatalf("expected timed-out failed task, got %+v (ok=%v)", snap, ok)
	}
	if session.AvailableCPU != 4 || session.AvailableMemMB != 4096 || session.ActiveLeaseCount != 0 {
		t.Fatalf("expected capacity restored after timeout, got %+v", session)
	}
}

func TestManagerEnforcesWorkflowConcurrencyLimit(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	assigned := make(chan TaskAssignment, 4)
	reg.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  8,
		TotalMemoryMB:  8192,
		PushAssignment: func(a TaskAssignment) error { assigned <- a; return nil },
	})
	ctx := context.Background()
	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID:       "wf_concurrency_limit",
		Name:             "concurrency_limit",
		Version:          "1.0.0",
		ConcurrencyLimit: 1,
		Tasks: []TaskSubmission{
			{TaskID: "t1", Entrypoint: "m:t1", Resources: ResourceSpec{CPUCores: 1, MemoryMB: 64}},
			{TaskID: "t2", Entrypoint: "m:t2", Resources: ResourceSpec{CPUCores: 1, MemoryMB: 64}},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}
	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected exactly one dispatch under the limit, got %d", dispatched)
	}
	first := <-assigned
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID:  first.LeaseID,
		WorkerID: "w1",
		TaskID:   first.TaskID,
		Status:   "SUCCESS",
	}); err != nil {
		t.Fatalf("first report error: %v", err)
	}
	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected second dispatch after first completes, got %d", dispatched)
	}
	second := <-assigned
	if second.TaskID == first.TaskID {
		t.Fatalf("expected the other task to dispatch second, got %+v after %+v", second, first)
	}
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID:  second.LeaseID,
		WorkerID: "w1",
		TaskID:   second.TaskID,
		Status:   "SUCCESS",
	}); err != nil {
		t.Fatalf("second report error: %v", err)
	}
	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected COMPLETED workflow, got %+v (ok=%v)", snap, ok)
	}
}

func TestSubmitWorkflowValidatesAndDoesNotMutateCaller(t *testing.T) {
	mgr := NewManager(NewRegistry(15*time.Second), nil, nil)
	ctx := context.Background()

	invalid := &WorkflowSubmission{
		WorkflowID: "wf_invalid",
		Name:       "invalid",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{
				TaskID:           "t1",
				Entrypoint:       "m:t1",
				Dependencies:     []string{"missing"},
				DependencyInputs: map[string]string{"value": "other"},
			},
		},
	}
	if _, err := mgr.SubmitWorkflow(ctx, invalid); !errors.Is(err, ErrInvalidWorkflowSubmission) {
		t.Fatalf("expected invalid submission error, got %v", err)
	}

	original := &WorkflowSubmission{
		Name:    "clone_test",
		Version: "1.0.0",
		Tasks: []TaskSubmission{
			{TaskID: "t1", Entrypoint: "m:t1", RetryPolicy: RetryPolicy{}},
		},
	}
	wfID, err := mgr.SubmitWorkflow(ctx, original)
	if err != nil {
		t.Fatalf("submit clone test error: %v", err)
	}
	if wfID == "" {
		t.Fatal("expected generated workflow ID")
	}
	if original.WorkflowID != "" || original.Tasks[0].RetryPolicy.MaxAttempts != 0 {
		t.Fatalf("caller submission was mutated: %+v", original)
	}
}

type fakeCacheEvaluator struct {
	outputs map[string]string
}

func (f fakeCacheEvaluator) LookupAndMark(
	_ context.Context,
	_ string,
	_ *TaskSubmission,
	_ map[string]string,
) (map[string]string, bool) {
	return f.outputs, true
}

func (f fakeCacheEvaluator) Record(_ *TaskSubmission, _, _ map[string]string) string {
	return ""
}

func TestManagerCheckpointsCacheHitCompletions(t *testing.T) {
	repo, err := storage.NewFileWALStore(filepath.Join(t.TempDir(), "cache-hit.wal.jsonl"))
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}
	reg := NewRegistry(15 * time.Second)
	reg.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(TaskAssignment) error { return nil },
	})
	mgr := NewManager(reg, nil, fakeCacheEvaluator{outputs: map[string]string{"out": "cached"}})
	mgr.SetRepository(repo)

	ctx := context.Background()
	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_cache_checkpoint",
		Name:       "cache_checkpoint",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{
				TaskID:      "t1",
				Entrypoint:  "m:t1",
				CachePolicy: CachePolicy{Enabled: true},
			},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}
	mgr.DispatchReady(ctx)

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" || snap.Tasks[0].Status != "CACHED" {
		t.Fatalf("expected cached completion, got %+v (ok=%v)", snap, ok)
	}
	_, checkpoints, err := repo.LoadAllWorkflows(ctx)
	if err != nil {
		t.Fatalf("load checkpoints: %v", err)
	}
	cps := checkpoints[wfID]
	if len(cps) != 1 || cps[0].Status != "CACHED" || cps[0].OutputArtifacts["out"] != "cached" {
		t.Fatalf("expected CACHED checkpoint, got %+v", cps)
	}
}

func TestManagerCancelWorkflowReleasesLeasesAndIgnoresLateReport(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	assigned := make(chan TaskAssignment, 1)
	cancellations := make(chan TaskCancellationOrder, 1)
	session := &WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(a TaskAssignment) error { assigned <- a; return nil },
		PushCancellation: func(order TaskCancellationOrder) error {
			cancellations <- order
			return nil
		},
	}
	reg.Register(session)

	ctx := context.Background()
	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_cancel_running",
		Name:       "cancel_running",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{TaskID: "t1", Entrypoint: "m:t1", Resources: ResourceSpec{CPUCores: 1, MemoryMB: 64}},
			{TaskID: "t2", Entrypoint: "m:t2", Dependencies: []string{"t1"}, Resources: ResourceSpec{CPUCores: 1, MemoryMB: 64}},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}
	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected one dispatch before cancel, got %d", dispatched)
	}
	assignment := <-assigned

	if err := mgr.CancelWorkflow(ctx, wfID); err != nil {
		t.Fatalf("cancel workflow error: %v", err)
	}
	select {
	case order := <-cancellations:
		if order.LeaseID != assignment.LeaseID || order.TaskID != "t1" || order.WorkflowID != wfID {
			t.Fatalf("unexpected cancellation order: %+v", order)
		}
	default:
		t.Fatal("expected a cancellation order for the running task")
	}
	if session.AvailableCPU != 4 || session.AvailableMemMB != 4096 || session.ActiveLeaseCount != 0 {
		t.Fatalf("expected lease capacity to be restored, got %+v", session)
	}

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "CANCELLED" || len(snap.Tasks) != 2 || snap.Tasks[0].Status != "CANCELLED" || snap.Tasks[1].Status != "CANCELLED" {
		t.Fatalf("unexpected cancelled snapshot: %+v (ok=%v)", snap, ok)
	}

	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID:  assignment.LeaseID,
		WorkerID: "w1",
		TaskID:   "t1",
		Status:   "SUCCESS",
	}); err != nil {
		t.Fatalf("late report after cancel should be ignored, got %v", err)
	}
	snap, ok = mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "CANCELLED" {
		t.Fatalf("late report changed cancelled workflow: %+v (ok=%v)", snap, ok)
	}
}

type failingWorkflowRepo struct{}

func (failingWorkflowRepo) SaveWorkflow(_ context.Context, _ *storage.WorkflowRecord) error {
	return errors.New("persist failed")
}

func (failingWorkflowRepo) UpdateWorkflowStatus(
	_ context.Context,
	_, _ string,
	_ *time.Time,
) error {
	return nil
}

func (failingWorkflowRepo) SaveTaskCheckpoint(_ context.Context, _ *storage.TaskCheckpoint) error {
	return nil
}

func (failingWorkflowRepo) LoadAllWorkflows(
	_ context.Context,
) ([]storage.WorkflowRecord, map[string][]storage.TaskCheckpoint, error) {
	return nil, nil, nil
}

func TestSubmitWorkflowRollsBackWhenPersistenceFails(t *testing.T) {
	mgr := NewManager(NewRegistry(15*time.Second), nil, nil)
	mgr.SetRepository(failingWorkflowRepo{})
	ctx := context.Background()
	submission := &WorkflowSubmission{
		WorkflowID: "wf_submit_rollback",
		Name:       "submit_rollback",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{TaskID: "t1", Entrypoint: "m:t1"},
		},
	}

	if _, err := mgr.SubmitWorkflow(ctx, submission); err == nil {
		t.Fatal("expected persistence failure")
	}
	if _, ok := mgr.GetWorkflow("wf_submit_rollback"); ok {
		t.Fatal("failed submission must not remain active")
	}

	mgr.SetRepository(nil)
	if _, err := mgr.SubmitWorkflow(ctx, submission); err != nil {
		t.Fatalf("expected resubmission after rollback to succeed, got %v", err)
	}
}

func TestSubmitEmptyWorkflowCompletesImmediately(t *testing.T) {
	mgr := NewManager(NewRegistry(15*time.Second), nil, nil)
	wfID, err := mgr.SubmitWorkflow(context.Background(), &WorkflowSubmission{
		WorkflowID: "wf_empty",
		Name:       "empty",
		Version:    "1.0.0",
	})
	if err != nil {
		t.Fatalf("submit empty workflow error: %v", err)
	}
	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" || len(snap.Tasks) != 0 {
		t.Fatalf("expected immediately completed empty workflow, got %+v (ok=%v)", snap, ok)
	}
}

func TestManagerBoundsFinishedWorkflowSnapshots(t *testing.T) {
	mgr := NewManager(NewRegistry(15*time.Second), nil, nil)
	mgr.maxFinishedRuns = 2
	ctx := context.Background()
	for _, wfID := range []string{"wf_oldest", "wf_middle", "wf_newest"} {
		if _, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
			WorkflowID: wfID,
			Name:       "bounded_finished",
			Version:    "1.0.0",
		}); err != nil {
			t.Fatalf("submit %s: %v", wfID, err)
		}
	}
	if _, ok := mgr.GetWorkflow("wf_oldest"); ok {
		t.Fatal("expected oldest finished snapshot to be evicted")
	}
	for _, wfID := range []string{"wf_middle", "wf_newest"} {
		if _, ok := mgr.GetWorkflow(wfID); !ok {
			t.Fatalf("expected finished snapshot %s to be retained", wfID)
		}
	}
}

func TestManagerConcurrentDispatchReportsAndReads(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	assigned := make(chan TaskAssignment, 128)
	reg.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  128,
		TotalMemoryMB:  8192,
		PushAssignment: func(a TaskAssignment) error { assigned <- a; return nil },
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go mgr.RunLoop(ctx)

	const taskCount = 20
	tasks := make([]TaskSubmission, taskCount)
	for i := range tasks {
		tasks[i] = TaskSubmission{
			TaskID:     "task_" + string(rune('a'+i)),
			Entrypoint: "m:task",
			Resources:  ResourceSpec{CPUCores: 1, MemoryMB: 64},
		}
	}
	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_concurrent_stress",
		Name:       "concurrent_stress",
		Version:    "1.0.0",
		Tasks:      tasks,
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}

	stopReads := make(chan struct{})
	var readers sync.WaitGroup
	for i := 0; i < 4; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stopReads:
					return
				default:
					_, _ = mgr.GetWorkflow(wfID)
					mgr.TriggerDispatch()
				}
			}
		}()
	}

	var reporters sync.WaitGroup
	for received := 0; received < taskCount; received++ {
		assignment := receiveAssignment(t, assigned)
		reporters.Add(1)
		go func(a TaskAssignment) {
			defer reporters.Done()
			if err := mgr.HandleTaskReport(ctx, &TaskReport{
				LeaseID:  a.LeaseID,
				WorkerID: "w1",
				TaskID:   a.TaskID,
				Status:   "SUCCESS",
			}); err != nil {
				t.Errorf("report %s error: %v", a.TaskID, err)
			}
		}(assignment)
	}
	reporters.Wait()
	close(stopReads)
	readers.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for {
		snap, ok := mgr.GetWorkflow(wfID)
		if ok && snap.Status == "COMPLETED" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected COMPLETED workflow, got %+v (ok=%v)", snap, ok)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestManagerConcurrentCancelAndReport(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	assigned := make(chan TaskAssignment, 1)
	reg.Register(&WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  4096,
		PushAssignment: func(a TaskAssignment) error { assigned <- a; return nil },
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go mgr.RunLoop(ctx)

	wfID, err := mgr.SubmitWorkflow(ctx, &WorkflowSubmission{
		WorkflowID: "wf_concurrent_cancel",
		Name:       "concurrent_cancel",
		Version:    "1.0.0",
		Tasks: []TaskSubmission{
			{TaskID: "t1", Entrypoint: "m:t1", Resources: ResourceSpec{CPUCores: 1, MemoryMB: 64}},
		},
	})
	if err != nil {
		t.Fatalf("submit error: %v", err)
	}
	assignment := receiveAssignment(t, assigned)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := mgr.HandleTaskReport(ctx, &TaskReport{
			LeaseID:  assignment.LeaseID,
			WorkerID: "w1",
			TaskID:   "t1",
			Status:   "SUCCESS",
		}); err != nil {
			t.Errorf("concurrent report error: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := mgr.CancelWorkflow(ctx, wfID); err != nil {
			t.Errorf("concurrent cancel error: %v", err)
		}
	}()
	wg.Wait()

	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || (snap.Status != "COMPLETED" && snap.Status != "CANCELLED") {
		t.Fatalf("expected a terminal workflow after concurrent report/cancel, got %+v (ok=%v)", snap, ok)
	}
}
