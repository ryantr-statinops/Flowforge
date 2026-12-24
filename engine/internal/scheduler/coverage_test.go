package scheduler

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/graph"
	"github.com/ryantr-statinops/Flowforge/engine/internal/storage"
)

func TestHandlePreemptedLeaseRequeuesTask(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	ctx := context.Background()
	wfID, first, assigned := dispatchOneTask(t, mgr, reg, "wf_preempted", 0, 1)

	lease, ok := reg.LeaseByID(first.LeaseID)
	if !ok {
		t.Fatal("expected active lease for first assignment")
	}
	if err := mgr.HandlePreemptedLease(ctx, lease); err != nil {
		t.Fatalf("handle preempted lease: %v", err)
	}
	if err := mgr.HandlePreemptedLease(ctx, nil); !errors.Is(err, ErrLeaseMismatch) {
		t.Fatalf("nil lease: expected ErrLeaseMismatch, got %v", err)
	}

	if dispatched := mgr.DispatchReady(ctx); dispatched != 1 {
		t.Fatalf("expected redispatch after preemption, got %d", dispatched)
	}
	select {
	case second := <-assigned:
		if second.LeaseID == first.LeaseID {
			t.Fatal("expected a fresh lease after preemption")
		}
		if err := mgr.HandleTaskReport(ctx, &TaskReport{
			LeaseID: second.LeaseID, WorkerID: "w1", TaskID: "t1", Status: "SUCCESS",
		}); err != nil {
			t.Fatalf("success after preemption: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for redispatch after preemption")
	}
	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected COMPLETED after preemption recovery, got %+v (ok=%v)", snap, ok)
	}
}

func TestRegistryUnregisterReturnsActiveLeases(t *testing.T) {
	reg := NewRegistry(time.Second)
	reg.Register(&WorkerSession{
		WorkerID: "w1", TotalCPUCores: 2, TotalMemoryMB: 1024,
		PushAssignment: func(TaskAssignment) error { return nil },
	})
	lease := &Lease{LeaseID: "l1", WorkflowID: "wf1", TaskID: "t1"}
	if _, ok := reg.AcquireWorker(lease, ResourceSpec{CPUCores: 1, MemoryMB: 64}); !ok {
		t.Fatal("expected lease acquisition")
	}
	orphaned := reg.Unregister("w1")
	if len(orphaned) != 1 || orphaned[0].LeaseID != "l1" {
		t.Fatalf("expected orphaned lease l1, got %+v", orphaned)
	}
	if reg.WorkerCount() != 0 {
		t.Fatalf("expected worker removed, count=%d", reg.WorkerCount())
	}
	if got := reg.Unregister("w-unknown"); len(got) != 0 {
		t.Fatalf("expected no leases for unknown worker, got %+v", got)
	}
}

func TestValidateWorkflowSubmissionBranches(t *testing.T) {
	cases := []struct {
		sub  *WorkflowSubmission
		name string
	}{
		{sub: &WorkflowSubmission{WorkflowID: "wf", ConcurrencyLimit: -1}, name: "negative concurrency"},
		{sub: &WorkflowSubmission{Tasks: []TaskSubmission{{TaskID: "t", Resources: ResourceSpec{CPUCores: -1}}}}, name: "negative cpu"},
		{sub: &WorkflowSubmission{Tasks: []TaskSubmission{{TaskID: "t", Resources: ResourceSpec{MemoryMB: -1}}}}, name: "negative memory"},
		{sub: &WorkflowSubmission{Tasks: []TaskSubmission{{TaskID: "t", RetryPolicy: RetryPolicy{BackoffInitialMs: -1}}}}, name: "negative backoff"},
		{sub: &WorkflowSubmission{Tasks: []TaskSubmission{{TaskID: "t", TimeoutSeconds: -1}}}, name: "negative timeout"},
		{sub: &WorkflowSubmission{Tasks: []TaskSubmission{{TaskID: "t", EstimatedDurationMs: -1}}}, name: "negative estimated duration"},
		{sub: &WorkflowSubmission{Tasks: []TaskSubmission{{TaskID: "t", Operator: "shell"}}}, name: "bad operator"},
		{sub: &WorkflowSubmission{Tasks: []TaskSubmission{{TaskID: "t", Dependencies: []string{"d"}, DependencyInputs: map[string]string{"": "d"}}}}, name: "empty dependency input name"},
		{sub: &WorkflowSubmission{Tasks: []TaskSubmission{{TaskID: "t", Dependencies: []string{"d"}, DependencyInputs: map[string]string{"in": "zzz"}}}}, name: "unknown dependency input"},
	}
	for _, tc := range cases {
		if err := validateWorkflowSubmission(tc.sub); !errors.Is(err, ErrInvalidWorkflowSubmission) {
			t.Errorf("%s: expected ErrInvalidWorkflowSubmission, got %v", tc.name, err)
		}
	}
	if err := validateWorkflowSubmission(nil); err == nil {
		t.Error("expected error for nil submission")
	}
}

func TestSubmitWorkflowNilInvalidAndDuplicate(t *testing.T) {
	mgr := NewManager(NewRegistry(time.Second), nil, nil)
	ctx := context.Background()
	if _, err := mgr.SubmitWorkflow(ctx, nil); !errors.Is(err, ErrInvalidWorkflowSubmission) {
		t.Fatalf("nil submission: expected ErrInvalidWorkflowSubmission, got %v", err)
	}
	bad := &WorkflowSubmission{WorkflowID: "wf_bad", ConcurrencyLimit: -1}
	if _, err := mgr.SubmitWorkflow(ctx, bad); !errors.Is(err, ErrInvalidWorkflowSubmission) {
		t.Fatalf("invalid submission: expected ErrInvalidWorkflowSubmission, got %v", err)
	}
	good := &WorkflowSubmission{
		WorkflowID: "wf_dup", Name: "dup", Version: "1.0.0",
		Tasks: []TaskSubmission{{TaskID: "t1", Entrypoint: "m:t1"}},
	}
	if _, err := mgr.SubmitWorkflow(ctx, good); err != nil {
		t.Fatalf("submit: %v", err)
	}
	if _, err := mgr.SubmitWorkflow(ctx, good); !errors.Is(err, ErrDuplicateWorkflow) {
		t.Fatalf("duplicate: expected ErrDuplicateWorkflow, got %v", err)
	}
}

func TestCancelWorkflowUnknownAndTerminal(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	ctx := context.Background()
	if err := mgr.CancelWorkflow(ctx, "wf_missing"); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("cancel unknown: expected ErrWorkflowNotFound, got %v", err)
	}

	wfID, first, _ := dispatchOneTask(t, mgr, reg, "wf_cancel_terminal", 0, 1)
	if err := mgr.HandleTaskReport(ctx, &TaskReport{
		LeaseID: first.LeaseID, WorkerID: "w1", TaskID: "t1", Status: "SUCCESS",
	}); err != nil {
		t.Fatalf("success report: %v", err)
	}
	if err := mgr.CancelWorkflow(ctx, wfID); err != nil {
		t.Fatalf("cancel terminal workflow must be a no-op: %v", err)
	}
	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected terminal workflow to stay COMPLETED, got %+v (ok=%v)", snap, ok)
	}
}

func TestHandleTaskReportValidationBranches(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	ctx := context.Background()
	_, first, _ := dispatchOneTask(t, mgr, reg, "wf_report_validation", 0, 1)

	if err := mgr.HandleTaskReport(ctx, nil); err == nil {
		t.Fatal("expected error for nil report")
	}
	if err := mgr.HandleTaskReport(ctx, &TaskReport{TaskID: "t1", Status: "SUCCESS"}); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("empty lease: expected ErrLeaseNotFound, got %v", err)
	}
	mismatches := []struct {
		report *TaskReport
		name   string
	}{
		{report: &TaskReport{LeaseID: first.LeaseID, TaskID: "other", WorkerID: "w1", Status: "SUCCESS"}, name: "task mismatch"},
		{report: &TaskReport{LeaseID: first.LeaseID, WorkflowID: "wf_other", TaskID: "t1", WorkerID: "w1", Status: "SUCCESS"}, name: "workflow mismatch"},
		{report: &TaskReport{LeaseID: first.LeaseID, TaskID: "t1", WorkerID: "w_other", Status: "SUCCESS"}, name: "worker mismatch"},
	}
	for _, tc := range mismatches {
		if err := mgr.HandleTaskReport(ctx, tc.report); !errors.Is(err, ErrLeaseMismatch) {
			t.Errorf("%s: expected ErrLeaseMismatch, got %v", tc.name, err)
		}
	}
	// Unknown lease with a non-terminal task surface must error, not succeed.
	unknown := &TaskReport{LeaseID: "lease_ghost", WorkflowID: "wf_report_validation", TaskID: "t1", Status: "SUCCESS"}
	if err := mgr.HandleTaskReport(ctx, unknown); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("unknown lease: expected ErrLeaseNotFound, got %v", err)
	}
}

func TestRetryBackoffBranches(t *testing.T) {
	if got := retryBackoff(RetryPolicy{BackoffInitialMs: 100}, 0); got != 100*time.Millisecond {
		t.Fatalf("attempts=0 must clamp to initial backoff, got %v", got)
	}
	if got := retryBackoff(RetryPolicy{BackoffInitialMs: 100, BackoffMultiplier: 0}, 3); got != 400*time.Millisecond {
		t.Fatalf("zero multiplier must default to 2x (100ms*2*2), got %v", got)
	}
	if got := retryBackoff(RetryPolicy{BackoffInitialMs: 20_000, BackoffMultiplier: 4}, 5); got != 30*time.Second {
		t.Fatalf("expected backoff capped at 30s, got %v", got)
	}
	if got := nodeStateString(graph.NodeState(99)); got != "UNKNOWN" {
		t.Fatalf("expected UNKNOWN node state label, got %q", got)
	}
}

func TestScheduleRetryReplaceCancelAndRetryDueGuards(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	ctx := context.Background()
	wfID, _, _ := dispatchOneTask(t, mgr, reg, "wf_retry_guards", 0, 3)

	mgr.mu.RLock()
	run := mgr.runs[wfID]
	mgr.mu.RUnlock()
	if run == nil {
		t.Fatal("expected workflow run to exist")
	}
	key := retryKey(wfID, graph.NodeID(0))
	// Scheduling twice must replace (stop) the previous timer.
	mgr.scheduleRetry(run, graph.NodeID(0), time.Hour)
	mgr.scheduleRetry(run, graph.NodeID(0), time.Hour)

	// Cancelling the workflow stops the pending retry timers.
	if err := mgr.CancelWorkflow(ctx, wfID); err != nil {
		t.Fatalf("cancel workflow: %v", err)
	}
	mgr.retryMu.Lock()
	_, timerPresent := mgr.retryTimers[key]
	mgr.retryMu.Unlock()
	if timerPresent {
		t.Fatalf("expected retry timer stopped on cancel, present=%v", timerPresent)
	}

	// A retry coming due after cancellation is a no-op.
	mgr.retryDue(run, graph.NodeID(0), key)
	snap, ok := mgr.GetWorkflow(wfID)
	if !ok || snap.Status != "CANCELLED" {
		t.Fatalf("expected workflow to stay CANCELLED, got %+v (ok=%v)", snap, ok)
	}

	if err := mgr.requeuePoppedNode(nil, graph.NodeID(0)); err == nil {
		t.Fatal("expected error requeueing on nil run")
	}
	if err := mgr.requeuePoppedNode(&workflowRun{}, graph.NodeID(0)); err == nil {
		t.Fatal("expected error requeueing with nil state")
	}
}

func TestFinishedRetentionEvictsOldestRun(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	mgr := NewManager(reg, nil, nil)
	mgr.maxFinishedRuns = 1
	ctx := context.Background()

	for _, wfID := range []string{"wf_evict_1", "wf_evict_2"} {
		_, assignment, _ := dispatchOneTask(t, mgr, reg, wfID, 0, 1)
		if err := mgr.HandleTaskReport(ctx, &TaskReport{
			LeaseID: assignment.LeaseID, WorkerID: "w1", TaskID: "t1", Status: "SUCCESS",
		}); err != nil {
			t.Fatalf("complete %s: %v", wfID, err)
		}
	}
	if _, ok := mgr.GetWorkflow("wf_evict_1"); ok {
		t.Fatal("expected oldest finished run to be evicted beyond retention limit")
	}
	if snap, ok := mgr.GetWorkflow("wf_evict_2"); !ok || snap.Status != "COMPLETED" {
		t.Fatalf("expected newest finished run retained, got %+v (ok=%v)", snap, ok)
	}
}

func TestRegistryEdgeBranches(t *testing.T) {
	reg := NewRegistry(0) // non-positive TTL falls back to the default.
	if reg.leaseTTL != 15*time.Second {
		t.Fatalf("expected default lease TTL, got %v", reg.leaseTTL)
	}
	if reg.RenewHeartbeat("w-missing", 1, 1) {
		t.Fatal("heartbeat for unknown worker must return false")
	}
	if _, ok := reg.WorkerByID("w-missing"); ok {
		t.Fatal("expected WorkerByID miss for unknown worker")
	}
	if reg.HasAvailableWorker() {
		t.Fatal("expected no available worker in empty registry")
	}
	if _, ok := reg.ReleaseLease("lease-missing"); ok {
		t.Fatal("expected ReleaseLease miss for unknown lease")
	}

	reg.Register(&WorkerSession{
		WorkerID: "w1", TotalCPUCores: 2, TotalMemoryMB: 1024,
		PushAssignment: func(TaskAssignment) error { return nil },
	})
	lease := &Lease{LeaseID: "l-edge", WorkflowID: "wf-edge", TaskID: "t1"}
	if _, ok := reg.AcquireWorker(lease, ResourceSpec{CPUCores: 1, MemoryMB: 64}); !ok {
		t.Fatal("expected lease acquisition")
	}
	if !reg.HasAvailableWorker() {
		t.Fatal("expected remaining capacity to report an available worker")
	}
	// Capacity restore must tolerate a lease whose worker session is gone
	// (Unregister already reaps leases, so plant one directly).
	reg.mu.Lock()
	reg.leases["l-ghost"] = &Lease{LeaseID: "l-ghost", WorkflowID: "wf-edge", TaskID: "t1", WorkerID: "ghost", CPUCost: 1, MemoryCostMB: 64}
	reg.mu.Unlock()
	if _, ok := reg.ReleaseLease("l-ghost"); !ok {
		t.Fatal("expected lease release to succeed even without the worker session")
	}
	// Register clamps negative capacity and oversized availability.
	reg.Register(&WorkerSession{
		WorkerID: "w-clamp", TotalCPUCores: -3, TotalMemoryMB: -5,
		AvailableCPU: 99, AvailableMemMB: 99, ActiveLeaseCount: -2,
	})
	clamped, ok := reg.WorkerByID("w-clamp")
	if !ok || clamped.TotalCPUCores != 0 || clamped.TotalMemoryMB != 0 || clamped.ActiveLeaseCount != 0 {
		t.Fatalf("expected clamped session, got %+v", clamped)
	}
	if !reg.RenewHeartbeat("w-clamp", 0, 0) {
		t.Fatal("expected heartbeat renewal for known worker")
	}
}

func TestTraceIDForUnknownWorkflow(t *testing.T) {
	mgr := NewManager(NewRegistry(time.Second), nil, nil)
	if got := mgr.traceIDForWorkflow("wf-missing"); got != "" {
		t.Fatalf("expected empty trace ID for unknown workflow, got %q", got)
	}
}

func TestCloneWorkflowSubmissionNilAndRecoverSkipsCorruptRecord(t *testing.T) {
	if got := cloneWorkflowSubmission(nil); got != nil {
		t.Fatalf("expected nil clone for nil submission, got %+v", got)
	}

	walPath := filepath.Join(t.TempDir(), "corrupt.wal.jsonl")
	repo, err := storage.NewFileWALStore(walPath)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	ctx := context.Background()
	if err := repo.SaveWorkflow(ctx, &storage.WorkflowRecord{
		WorkflowID: "wf_corrupt", Name: "corrupt", Version: "1.0.0", Status: "RUNNING", RawSpecJSON: "{not-json",
	}); err != nil {
		t.Fatalf("save corrupt record: %v", err)
	}
	mgr := NewManager(NewRegistry(time.Second), nil, nil)
	mgr.SetRepository(repo)
	recovered, err := mgr.Recover(ctx)
	if err != nil {
		t.Fatalf("recover must skip corrupt records without failing: %v", err)
	}
	if recovered != 0 {
		t.Fatalf("expected 0 recovered workflows from corrupt WAL, got %d", recovered)
	}
	if _, ok := mgr.GetWorkflow("wf_corrupt"); ok {
		t.Fatal("corrupt workflow must not be loaded")
	}
}
