package scheduler

import (
	"testing"
	"time"
)

func TestRegistryReleaseLeaseRestoresStoredCostsOnce(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	session := &WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  4,
		TotalMemoryMB:  1024,
		PushAssignment: func(TaskAssignment) error { return nil },
	}
	reg.Register(session)

	lease := &Lease{LeaseID: "l1", WorkflowID: "wf1", TaskID: "t1"}
	if _, ok := reg.AcquireWorker(lease, ResourceSpec{CPUCores: 2, MemoryMB: 512}); !ok {
		t.Fatal("expected lease acquisition to succeed")
	}
	if session.AvailableCPU != 2 || session.AvailableMemMB != 512 || session.ActiveLeaseCount != 1 {
		t.Fatalf("unexpected capacity after acquire: %+v", session)
	}

	if _, released := reg.ReleaseLease("l1"); !released {
		t.Fatal("expected first release to succeed")
	}
	if session.AvailableCPU != 4 || session.AvailableMemMB != 1024 || session.ActiveLeaseCount != 0 {
		t.Fatalf("expected capacity to be restored once, got %+v", session)
	}

	if _, released := reg.ReleaseLease("l1"); released {
		t.Fatal("expected second release to be a no-op")
	}
	if session.AvailableCPU != 4 || session.AvailableMemMB != 1024 || session.ActiveLeaseCount != 0 {
		t.Fatalf("duplicate release changed capacity: %+v", session)
	}
}

func TestRegistryExpiryRestoresCapacityOnce(t *testing.T) {
	reg := NewRegistry(10 * time.Millisecond)
	session := &WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  2,
		TotalMemoryMB:  512,
		PushAssignment: func(TaskAssignment) error { return nil },
	}
	reg.Register(session)

	lease := &Lease{LeaseID: "l1", WorkflowID: "wf1", TaskID: "t1"}
	if _, ok := reg.AcquireWorker(lease, ResourceSpec{CPUCores: 1, MemoryMB: 256}); !ok {
		t.Fatal("expected lease acquisition to succeed")
	}

	time.Sleep(20 * time.Millisecond)
	if expired := reg.ReapExpiredLeases(time.Now()); len(expired) != 1 {
		t.Fatalf("expected one expired lease, got %+v", expired)
	}
	if session.AvailableCPU != 2 || session.AvailableMemMB != 512 || session.ActiveLeaseCount != 0 {
		t.Fatalf("expected expiry to restore capacity, got %+v", session)
	}
	if expired := reg.ReapExpiredLeases(time.Now()); len(expired) != 0 {
		t.Fatalf("expected no further expired leases, got %+v", expired)
	}
	if session.AvailableCPU != 2 || session.AvailableMemMB != 512 || session.ActiveLeaseCount != 0 {
		t.Fatalf("second reap changed capacity: %+v", session)
	}
}

func TestRegistryClampsCapacityReports(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	session := &WorkerSession{
		WorkerID:         "w1",
		TotalCPUCores:    2,
		TotalMemoryMB:    100,
		AvailableCPU:     99,
		AvailableMemMB:   9999,
		ActiveLeaseCount: -1,
		PushAssignment:   func(TaskAssignment) error { return nil },
	}
	reg.Register(session)
	if session.AvailableCPU != 2 || session.AvailableMemMB != 100 || session.ActiveLeaseCount != 0 {
		t.Fatalf("expected registration capacity to be clamped, got %+v", session)
	}

	if !reg.RenewHeartbeat("w1", 99, 9999) {
		t.Fatal("expected heartbeat renewal to succeed")
	}
	if session.AvailableCPU != 2 || session.AvailableMemMB != 100 {
		t.Fatalf("expected heartbeat capacity to be clamped, got %+v", session)
	}
}

func TestRegistryBindAndUnregisterOwnSession(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	session := &WorkerSession{
		WorkerID:      "w1",
		TotalCPUCores: 2,
		TotalMemoryMB: 1024,
	}
	reg.Register(session)

	bound, ok := reg.BindWorkerSession("w1", func(TaskAssignment) error { return nil }, nil)
	if !ok || bound != session {
		t.Fatalf("expected session to bind once, bound=%v ok=%v", bound, ok)
	}
	if _, ok := reg.BindWorkerSession("w1", func(TaskAssignment) error { return nil }, nil); ok {
		t.Fatal("expected second bind to fail")
	}

	lease := &Lease{LeaseID: "l1", WorkflowID: "wf1", TaskID: "t1"}
	if _, ok := reg.AcquireWorker(lease, ResourceSpec{CPUCores: 1, MemoryMB: 64}); !ok {
		t.Fatal("expected lease acquisition after bind")
	}
	other := &WorkerSession{WorkerID: "w1"}
	if orphaned := reg.UnregisterSession("w1", other); len(orphaned) != 0 {
		t.Fatalf("foreign session must not unregister worker, got leases %+v", orphaned)
	}
	if reg.WorkerCount() != 1 {
		t.Fatal("expected worker to remain registered after foreign unregister")
	}
	orphaned := reg.UnregisterSession("w1", session)
	if len(orphaned) != 1 || orphaned[0].LeaseID != "l1" {
		t.Fatalf("expected owning session to return its lease, got %+v", orphaned)
	}
	if reg.WorkerCount() != 0 {
		t.Fatal("expected worker to be removed by owning session")
	}
}

func TestRegistryDoesNotAcquireBeyondCapacity(t *testing.T) {
	reg := NewRegistry(15 * time.Second)
	session := &WorkerSession{
		WorkerID:       "w1",
		TotalCPUCores:  1,
		TotalMemoryMB:  256,
		PushAssignment: func(TaskAssignment) error { return nil },
	}
	reg.Register(session)

	first := &Lease{LeaseID: "l1", WorkflowID: "wf1", TaskID: "t1"}
	if _, ok := reg.AcquireWorker(first, ResourceSpec{}); !ok {
		t.Fatal("expected first lease to succeed with default costs")
	}
	second := &Lease{LeaseID: "l2", WorkflowID: "wf1", TaskID: "t2"}
	if _, ok := reg.AcquireWorker(second, ResourceSpec{}); ok {
		t.Fatal("expected second lease to fail when capacity is exhausted")
	}
	if session.AvailableCPU != 0 || session.AvailableMemMB != 0 || session.ActiveLeaseCount != 1 {
		t.Fatalf("capacity must not go negative, got %+v", session)
	}
}
