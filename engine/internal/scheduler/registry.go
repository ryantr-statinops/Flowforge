package scheduler

import (
	"sync"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/graph"
)

// Lease represents an active task execution lease granted to a worker.
type Lease struct {
	GrantedAt    time.Time
	ExpiresAt    time.Time
	LeaseID      string
	WorkflowID   string
	WorkerID     string
	TaskID       string
	TraceID      string
	MemoryCostMB int64
	NodeID       graph.NodeID
	CPUCost      int32
	TimedOut     bool
}

// WorkerSession represents a connected worker capable of receiving task leases.
type WorkerSession struct {
	LastHeartbeat    time.Time
	PushAssignment   func(TaskAssignment) error
	PushCancellation func(TaskCancellationOrder) error
	WorkerID         string
	Hostname         string
	TotalMemoryMB    int64
	AvailableMemMB   int64
	ActiveLeaseCount int
	TotalCPUCores    int32
	AvailableCPU     int32
	GPUAvailable     bool
}

// Registry tracks connected workers and active task leases.
type Registry struct {
	workers  map[string]*WorkerSession
	leases   map[string]*Lease
	leaseTTL time.Duration
	mu       sync.Mutex
}

// NewRegistry creates a thread-safe worker and lease registry.
func NewRegistry(leaseTTL time.Duration) *Registry {
	if leaseTTL <= 0 {
		leaseTTL = 15 * time.Second
	}
	return &Registry{
		workers:  make(map[string]*WorkerSession),
		leases:   make(map[string]*Lease),
		leaseTTL: leaseTTL,
	}
}

// Register adds or updates a worker session in the registry.
func (r *Registry) Register(session *WorkerSession) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if session.TotalCPUCores < 0 {
		session.TotalCPUCores = 0
	}
	if session.TotalMemoryMB < 0 {
		session.TotalMemoryMB = 0
	}
	if session.AvailableCPU <= 0 {
		session.AvailableCPU = session.TotalCPUCores
	} else if session.TotalCPUCores > 0 && session.AvailableCPU > session.TotalCPUCores {
		session.AvailableCPU = session.TotalCPUCores
	}
	if session.AvailableMemMB <= 0 {
		session.AvailableMemMB = session.TotalMemoryMB
	} else if session.TotalMemoryMB > 0 && session.AvailableMemMB > session.TotalMemoryMB {
		session.AvailableMemMB = session.TotalMemoryMB
	}
	if session.ActiveLeaseCount < 0 {
		session.ActiveLeaseCount = 0
	}
	session.LastHeartbeat = time.Now()
	r.workers[session.WorkerID] = session
}

// BindWorkerSession attaches stream callbacks to a previously registered
// worker session. It fails if the worker is unknown or already bound.
func (r *Registry) BindWorkerSession(
	workerID string,
	pushAssignment func(TaskAssignment) error,
	pushCancellation func(TaskCancellationOrder) error,
) (*WorkerSession, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	session, ok := r.workers[workerID]
	if !ok || session.PushAssignment != nil {
		return nil, false
	}
	session.PushAssignment = pushAssignment
	session.PushCancellation = pushCancellation
	session.LastHeartbeat = time.Now()
	return session, true
}

// UnregisterSession removes a worker only when the supplied session is the
// currently registered session, and returns its active leases.
func (r *Registry) UnregisterSession(workerID string, session *WorkerSession) []*Lease {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.workers[workerID] != session {
		return nil
	}
	delete(r.workers, workerID)
	var orphaned []*Lease
	for id, lease := range r.leases {
		if lease.WorkerID == workerID {
			orphaned = append(orphaned, lease)
			delete(r.leases, id)
		}
	}
	return orphaned
}

// Unregister removes a worker and returns any active leases it was holding.
func (r *Registry) Unregister(workerID string) []*Lease {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.workers, workerID)
	var orphaned []*Lease
	for id, lease := range r.leases {
		if lease.WorkerID == workerID {
			orphaned = append(orphaned, lease)
			delete(r.leases, id)
		}
	}
	return orphaned
}

// RenewHeartbeat updates a worker's capacity and extends all its active leases.
func (r *Registry) RenewHeartbeat(workerID string, availCPU int32, availMem int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	w, ok := r.workers[workerID]
	if !ok {
		return false
	}
	now := time.Now()
	w.LastHeartbeat = now
	if availCPU > 0 {
		if w.TotalCPUCores > 0 && availCPU > w.TotalCPUCores {
			availCPU = w.TotalCPUCores
		}
		w.AvailableCPU = availCPU
	}
	if availMem > 0 {
		if w.TotalMemoryMB > 0 && availMem > w.TotalMemoryMB {
			availMem = w.TotalMemoryMB
		}
		w.AvailableMemMB = availMem
	}

	newExp := now.Add(r.leaseTTL)
	for _, lease := range r.leases {
		if lease.WorkerID == workerID {
			lease.ExpiresAt = newExp
		}
	}
	return true
}

// AcquireWorker finds an idle worker matching req and records the lease.
func (r *Registry) AcquireWorker(lease *Lease, req ResourceSpec) (*WorkerSession, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	cpuCost := req.CPUCores
	if cpuCost <= 0 {
		cpuCost = 1
	}
	memCost := req.MemoryMB
	if memCost <= 0 {
		memCost = 256
	}
	for _, w := range r.workers {
		if w.PushAssignment == nil {
			continue
		}
		if req.GPURequired && !w.GPUAvailable {
			continue
		}
		if w.AvailableCPU < cpuCost {
			continue
		}
		if w.AvailableMemMB < memCost {
			continue
		}
		w.AvailableCPU -= cpuCost
		w.AvailableMemMB -= memCost
		w.ActiveLeaseCount++
		lease.CPUCost = cpuCost
		lease.MemoryCostMB = memCost
		lease.WorkerID = w.WorkerID
		lease.GrantedAt = time.Now()
		expiresAt := lease.GrantedAt.Add(r.leaseTTL)
		lease.TimedOut = false
		if !lease.ExpiresAt.IsZero() && lease.ExpiresAt.After(lease.GrantedAt) && lease.ExpiresAt.Before(expiresAt) {
			expiresAt = lease.ExpiresAt
			lease.TimedOut = true
		}
		lease.ExpiresAt = expiresAt
		r.leases[lease.LeaseID] = lease
		return w, true
	}
	return nil, false
}

// ReleaseLease removes a lease and restores the worker's available capacity
// using the resource costs recorded when the lease was granted.
func (r *Registry) ReleaseLease(leaseID string) (*Lease, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	lease, ok := r.leases[leaseID]
	if !ok {
		return nil, false
	}
	delete(r.leases, leaseID)
	r.restoreLeaseCapacityLocked(lease)
	return lease, true
}

// LeaseByID returns a copy of an active lease.
func (r *Registry) LeaseByID(leaseID string) (*Lease, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lease, ok := r.leases[leaseID]
	if !ok {
		return nil, false
	}
	cp := *lease
	return &cp, true
}

func (r *Registry) restoreLeaseCapacityLocked(lease *Lease) {
	w, exists := r.workers[lease.WorkerID]
	if !exists {
		return
	}
	cpuCost := lease.CPUCost
	if cpuCost <= 0 {
		cpuCost = 1
	}
	memCost := lease.MemoryCostMB
	if memCost <= 0 {
		memCost = 256
	}
	w.AvailableCPU += cpuCost
	if w.AvailableCPU > w.TotalCPUCores {
		w.AvailableCPU = w.TotalCPUCores
	}
	w.AvailableMemMB += memCost
	if w.AvailableMemMB > w.TotalMemoryMB {
		w.AvailableMemMB = w.TotalMemoryMB
	}
	if w.ActiveLeaseCount > 0 {
		w.ActiveLeaseCount--
	}
}

// ReapExpiredLeases removes and returns all leases whose ExpiresAt has passed.
func (r *Registry) ReapExpiredLeases(now time.Time) []*Lease {
	r.mu.Lock()
	defer r.mu.Unlock()

	var expired []*Lease
	for id, lease := range r.leases {
		if now.After(lease.ExpiresAt) {
			delete(r.leases, id)
			r.restoreLeaseCapacityLocked(lease)
			expired = append(expired, lease)
		}
	}
	return expired
}

// LeasesByWorkflow returns copies of active leases for a workflow.
func (r *Registry) LeasesByWorkflow(workflowID string) []*Lease {
	r.mu.Lock()
	defer r.mu.Unlock()
	leases := make([]*Lease, 0)
	for _, lease := range r.leases {
		if lease.WorkflowID != workflowID {
			continue
		}
		cp := *lease
		leases = append(leases, &cp)
	}
	return leases
}

// WorkerByID returns a copy of a registered worker session.
func (r *Registry) WorkerByID(workerID string) (*WorkerSession, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	worker, ok := r.workers[workerID]
	if !ok {
		return nil, false
	}
	cp := *worker
	return &cp, true
}

// ActiveLeaseCount returns the number of active leases for a workflow.
func (r *Registry) ActiveLeaseCount(workflowID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := 0
	for _, lease := range r.leases {
		if lease.WorkflowID == workflowID {
			count++
		}
	}
	return count
}

// ActiveLeaseCountTotal returns the number of active leases across all workflows.
func (r *Registry) ActiveLeaseCountTotal() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.leases)
}

// WorkerCount returns the number of currently registered workers.
func (r *Registry) WorkerCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.workers)
}

// HasAvailableWorker reports whether at least one worker has idle CPU capacity.
func (r *Registry) HasAvailableWorker() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.workers {
		if w.PushAssignment != nil && w.AvailableCPU > 0 {
			return true
		}
	}
	return false
}
