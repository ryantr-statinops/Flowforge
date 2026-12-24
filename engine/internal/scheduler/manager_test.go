package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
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
	if !ok || len(snap.Tasks) != 1 || snap.Tasks[0].Status != "READY" {
		t.Fatalf("expected task to return to READY after push failure, got %+v (ok=%v)", snap, ok)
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
