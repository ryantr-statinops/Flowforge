package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ryantr-statinops/Flowforge/engine/internal/extensions"
	"github.com/ryantr-statinops/Flowforge/engine/internal/graph"
	"github.com/ryantr-statinops/Flowforge/engine/internal/storage"
)

var (
	// ErrWorkflowNotFound is returned when querying an unknown workflow ID.
	ErrWorkflowNotFound = errors.New("workflow not found")
	// ErrDuplicateWorkflow is returned when submitting a workflow ID that already exists.
	ErrDuplicateWorkflow = errors.New("duplicate workflow id")
)

type taskRuntime struct {
	spec     TaskSubmission
	errMsg   string
	attempts int
	mu       sync.Mutex
}

func (rt *taskRuntime) incrementAttempts() int {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.attempts++
	return rt.attempts
}

func (rt *taskRuntime) recordError(message string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.errMsg = message
}

func (rt *taskRuntime) setAttempts(attempts int) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.attempts = attempts
}

func (rt *taskRuntime) snapshot() (int, string) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.attempts, rt.errMsg
}

type workflowRun struct {
	createdAt  time.Time
	dag        *graph.DAG
	state      *graph.ExecutionState
	artifacts  map[string]map[string]string
	finishedAt *time.Time
	status     string
	tasks      []taskRuntime
	sub        WorkflowSubmission
	cancelled  bool
}

// CacheEvaluator checks and records content-addressed task outputs.
type CacheEvaluator interface {
	LookupAndMark(ctx context.Context, wfID string, task *TaskSubmission, upstreamArtifacts map[string]string) (outputs map[string]string, hit bool)
	Record(task *TaskSubmission, upstreamArtifacts, outputs map[string]string) string
}

// Manager coordinates reactive in-memory DAG execution and worker task leasing.
type Manager struct {
	audit      extensions.AuditLogger
	cacheEval  CacheEvaluator
	repo       storage.Repository
	registry   *Registry
	runs       map[string]*workflowRun
	dispatchCh chan struct{}
	activeIDs  []string
	leaseSeq   atomic.Uint64
	mu         sync.RWMutex
}

// NewManager creates a reactive Manager backed by the given Registry and AuditLogger.
func NewManager(registry *Registry, audit extensions.AuditLogger, cacheEval CacheEvaluator) *Manager {
	return &Manager{
		registry:   registry,
		audit:      audit,
		cacheEval:  cacheEval,
		runs:       make(map[string]*workflowRun),
		dispatchCh: make(chan struct{}, 1024),
	}
}

// SetRepository attaches a durable storage repository for checkpointing and recovery.
func (m *Manager) SetRepository(repo storage.Repository) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.repo = repo
}

// SubmitWorkflow validates the DAG, builds its ExecutionState, and triggers immediate dispatch.
func (m *Manager) SubmitWorkflow(ctx context.Context, sub *WorkflowSubmission) (string, error) {
	if sub.WorkflowID == "" {
		sub.WorkflowID = fmt.Sprintf("wf_%s_%d", sub.Name, time.Now().UnixNano())
	}

	specs := make([]graph.NodeSpec, len(sub.Tasks))
	for i := range sub.Tasks {
		t := &sub.Tasks[i]
		specs[i] = graph.NodeSpec{
			ID:                  t.TaskID,
			Dependencies:        t.Dependencies,
			EstimatedDurationMs: t.EstimatedDurationMs,
			Priority:            t.Priority,
		}
	}

	dag, err := graph.BuildDAG(specs)
	if err != nil {
		return "", fmt.Errorf("submit workflow %q: %w", sub.WorkflowID, err)
	}
	state, err := graph.NewExecutionState(dag)
	if err != nil {
		return "", fmt.Errorf("submit workflow %q: %w", sub.WorkflowID, err)
	}

	tasks := make([]taskRuntime, len(sub.Tasks))
	for i := range sub.Tasks {
		t := &sub.Tasks[i]
		if t.RetryPolicy.MaxAttempts <= 0 {
			t.RetryPolicy.MaxAttempts = 1
		}
		tasks[i] = taskRuntime{spec: *t}
	}

	run := &workflowRun{
		sub:       *sub,
		dag:       dag,
		state:     state,
		tasks:     tasks,
		artifacts: make(map[string]map[string]string),
		status:    "RUNNING",
		createdAt: time.Now(),
	}

	m.mu.Lock()
	if _, exists := m.runs[sub.WorkflowID]; exists {
		m.mu.Unlock()
		return "", fmt.Errorf("submit workflow %q: %w", sub.WorkflowID, ErrDuplicateWorkflow)
	}
	m.runs[sub.WorkflowID] = run
	m.activeIDs = append(m.activeIDs, sub.WorkflowID)
	repo := m.repo
	m.mu.Unlock()

	if repo != nil {
		rawSpec, err := json.Marshal(sub)
		if err != nil {
			return "", fmt.Errorf("marshal workflow %q: %w", sub.WorkflowID, err)
		}
		if err := repo.SaveWorkflow(ctx, &storage.WorkflowRecord{
			WorkflowID:   sub.WorkflowID,
			Name:         sub.Name,
			Version:      sub.Version,
			PartitionKey: sub.Metadata.PartitionKey,
			Status:       "RUNNING",
			RawSpecJSON:  string(rawSpec),
			CreatedAt:    run.createdAt,
		}); err != nil {
			return "", fmt.Errorf("persist workflow %q: %w", sub.WorkflowID, err)
		}
	}

	if m.audit != nil {
		m.audit.LogEvent(ctx, &extensions.AuditEvent{
			Timestamp:  time.Now(),
			EventType:  "WORKFLOW_SUBMITTED",
			WorkflowID: sub.WorkflowID,
			Detail:     sub.Name,
		})
	}

	m.TriggerDispatch()
	return sub.WorkflowID, nil
}

// TriggerDispatch signals the reactive dispatcher without blocking.
func (m *Manager) TriggerDispatch() {
	select {
	case m.dispatchCh <- struct{}{}:
	default:
	}
}

// RunLoop listens for dispatch triggers and lease expirations until ctx is cancelled.
func (m *Manager) RunLoop(ctx context.Context) {
	reapTicker := time.NewTicker(1 * time.Second)
	defer reapTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.dispatchCh:
			m.DispatchReady(ctx)
		case now := <-reapTicker.C:
			m.handleExpiredLeases(ctx, now)
		}
	}
}

// DispatchReady drains ready tasks from active workflows and pushes leases to idle workers.
func (m *Manager) DispatchReady(ctx context.Context) int {
	m.mu.RLock()
	active := make([]*workflowRun, 0, len(m.activeIDs))
	for _, id := range m.activeIDs {
		if r, ok := m.runs[id]; ok && r.status == "RUNNING" {
			active = append(active, r)
		}
	}
	m.mu.RUnlock()

	dispatched := 0
	for _, run := range active {
		if !m.registry.HasAvailableWorker() {
			break
		}
		for m.registry.HasAvailableWorker() {
			nodeID, ok := run.state.PopReady()
			if !ok {
				break
			}

			taskRT := &run.tasks[nodeID]
			inputArts := m.collectUpstreamArtifacts(run, taskRT.spec.Dependencies)

			// Evaluate content-addressed Merkle cache before waking a worker.
			if m.cacheEval != nil && taskRT.spec.CachePolicy.Enabled {
				if outputs, hit := m.cacheEval.LookupAndMark(ctx, run.sub.WorkflowID, &taskRT.spec, inputArts); hit {
					m.mu.Lock()
					run.artifacts[taskRT.spec.TaskID] = outputs
					m.mu.Unlock()
					if _, err := run.state.MarkCompleted(nodeID, true); err != nil {
						slog.Error("mark cached task completed",
							"workflow_id", run.sub.WorkflowID,
							"task_id", taskRT.spec.TaskID,
							"err", err)
					} else {
						m.checkWorkflowCompletion(ctx, run)
					}
					continue
				}
			}

			leaseID := "lease_" + strconv.FormatUint(m.leaseSeq.Add(1), 10)
			lease := &Lease{
				LeaseID:    leaseID,
				WorkflowID: run.sub.WorkflowID,
				TaskID:     taskRT.spec.TaskID,
				NodeID:     nodeID,
			}

			worker, acquired := m.registry.AcquireWorker(lease, taskRT.spec.Resources)
			if !acquired {
				// PopReady moved the node to RUNNING. Return it to READY and stop
				// this pass; a later trigger can dispatch it to a suitable worker.
				if err := m.requeuePoppedNode(run, nodeID); err != nil {
					slog.Error("requeue popped node",
						"workflow_id", run.sub.WorkflowID,
						"node_id", nodeID,
						"err", err)
				}
				break
			}

			taskRT.incrementAttempts()
			assignment := TaskAssignment{
				LeaseID:               leaseID,
				WorkflowID:            run.sub.WorkflowID,
				TaskID:                taskRT.spec.TaskID,
				Entrypoint:            taskRT.spec.Entrypoint,
				ParamsJSON:            string(taskRT.spec.Params),
				PartitionKey:          run.sub.Metadata.PartitionKey,
				InputArtifacts:        inputArts,
				LeaseExpirationUnixMs: lease.ExpiresAt.UnixMilli(),
			}

			if err := worker.PushAssignment(assignment); err != nil {
				if _, released := m.registry.ReleaseLease(leaseID); !released {
					slog.Error("release lease after assignment push failure",
						"workflow_id", run.sub.WorkflowID,
						"task_id", taskRT.spec.TaskID,
						"lease_id", leaseID)
				}
				if requeueErr := m.requeuePoppedNode(run, nodeID); requeueErr != nil {
					slog.Error("requeue popped node after push failure",
						"workflow_id", run.sub.WorkflowID,
						"node_id", nodeID,
						"err", requeueErr)
				}
				// Do not retry the just-requeued node in this pass; doing so would
				// spin if the worker stream remains unavailable.
				break
			}
			dispatched++
		}
	}
	return dispatched
}

func (m *Manager) requeuePoppedNode(run *workflowRun, nodeID graph.NodeID) error {
	if run == nil || run.state == nil {
		return fmt.Errorf("requeue node %d: %w", nodeID, graph.ErrInvalidNodeID)
	}
	if err := run.state.Requeue(nodeID); err != nil {
		return fmt.Errorf("requeue popped node %d: %w", nodeID, err)
	}
	return nil
}

// HandleTaskReport processes a worker's completion or failure report and triggers downstream dispatch.
func (m *Manager) HandleTaskReport(ctx context.Context, report *TaskReport) error {
	m.mu.RLock()
	var targetRun *workflowRun
	var nodeID graph.NodeID
	var found bool
	for _, r := range m.runs {
		if id, ok := r.dag.Lookup(report.TaskID); ok && r.status == "RUNNING" {
			targetRun = r
			nodeID = id
			found = true
			break
		}
	}
	m.mu.RUnlock()

	if !found {
		return fmt.Errorf("handle task report %q: %w", report.TaskID, ErrWorkflowNotFound)
	}

	taskRT := &targetRun.tasks[nodeID]
	m.registry.ReleaseLease(report.LeaseID)

	switch report.Status {
	case "SUCCESS":
		if len(report.OutputArtifacts) > 0 {
			m.mu.Lock()
			targetRun.artifacts[report.TaskID] = report.OutputArtifacts
			m.mu.Unlock()
		}
		if m.cacheEval != nil && taskRT.spec.CachePolicy.Enabled {
			upArts := m.collectUpstreamArtifacts(targetRun, taskRT.spec.Dependencies)
			m.cacheEval.Record(&taskRT.spec, upArts, report.OutputArtifacts)
		}
		if _, err := targetRun.state.MarkCompleted(nodeID, false); err != nil {
			return fmt.Errorf("mark completed: %w", err)
		}
	case "PREEMPTED":
		if err := targetRun.state.Requeue(nodeID); err != nil {
			return fmt.Errorf("requeue preempted task: %w", err)
		}
		if m.audit != nil {
			m.audit.LogEvent(ctx, &extensions.AuditEvent{
				Timestamp:  time.Now(),
				EventType:  "TASK_PREEMPTED",
				WorkflowID: targetRun.sub.WorkflowID,
				TaskID:     report.TaskID,
			})
		}
		m.TriggerDispatch()
		return nil
	default:
		taskRT.recordError(report.ErrorMessage)
		if _, err := targetRun.state.MarkFailed(nodeID); err != nil {
			return fmt.Errorf("mark failed: %w", err)
		}
	}

	if m.repo != nil {
		st := "COMPLETED"
		if report.Status != "SUCCESS" {
			st = "FAILED"
		}
		attempts, errMessage := taskRT.snapshot()
		if err := m.repo.SaveTaskCheckpoint(ctx, &storage.TaskCheckpoint{
			WorkflowID:      targetRun.sub.WorkflowID,
			TaskID:          report.TaskID,
			Status:          st,
			Attempts:        attempts,
			ErrorMessage:    errMessage,
			OutputArtifacts: report.OutputArtifacts,
		}); err != nil {
			return fmt.Errorf("save task checkpoint: %w", err)
		}
	}

	m.checkWorkflowCompletion(ctx, targetRun)
	m.TriggerDispatch()
	return nil
}

// CancelWorkflow marks an active workflow as cancelled.
func (m *Manager) CancelWorkflow(ctx context.Context, workflowID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	run, ok := m.runs[workflowID]
	if !ok {
		return fmt.Errorf("cancel workflow %q: %w", workflowID, ErrWorkflowNotFound)
	}
	now := time.Now()
	run.cancelled = true
	run.status = "CANCELLED"
	run.finishedAt = &now

	if m.audit != nil {
		m.audit.LogEvent(ctx, &extensions.AuditEvent{
			Timestamp:  now,
			EventType:  "WORKFLOW_CANCELLED",
			WorkflowID: workflowID,
		})
	}
	return nil
}

// GetWorkflow returns a point-in-time snapshot of a workflow run.
func (m *Manager) GetWorkflow(workflowID string) (*WorkflowSnapshot, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	run, ok := m.runs[workflowID]
	if !ok {
		return nil, false
	}

	snapshots := make([]TaskSnapshot, len(run.tasks))
	for i := range run.tasks {
		tr := &run.tasks[i]
		st, err := run.state.NodeStatus(graph.NodeID(i))
		if err != nil {
			slog.Error("read node status", "workflow_id", run.sub.WorkflowID, "node_id", i, "err", err)
			st = graph.StatePending
		}
		attempts, errMessage := tr.snapshot()
		snapshots[i] = TaskSnapshot{
			TaskID:       tr.spec.TaskID,
			Entrypoint:   tr.spec.Entrypoint,
			Params:       tr.spec.Params,
			Status:       nodeStateString(st),
			Attempts:     attempts,
			ErrorMessage: errMessage,
		}
	}

	return &WorkflowSnapshot{
		WorkflowID:   run.sub.WorkflowID,
		Name:         run.sub.Name,
		Version:      run.sub.Version,
		PartitionKey: run.sub.Metadata.PartitionKey,
		Status:       run.status,
		CreatedAt:    run.createdAt,
		FinishedAt:   run.finishedAt,
		Tasks:        snapshots,
	}, true
}

func (m *Manager) collectUpstreamArtifacts(run *workflowRun, deps []string) map[string]string {
	if len(deps) == 0 {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make(map[string]string)
	for _, dep := range deps {
		for k, v := range run.artifacts[dep] {
			out[dep+"."+k] = v
		}
	}
	return out
}

func (m *Manager) checkWorkflowCompletion(ctx context.Context, run *workflowRun) {
	if !run.state.IsDone() {
		return
	}
	now := time.Now()
	m.mu.Lock()
	var completedStatus string
	if run.status == "RUNNING" {
		if run.state.HasFailures() {
			run.status = "FAILED"
		} else {
			run.status = "COMPLETED"
		}
		run.finishedAt = &now
		completedStatus = run.status
	}
	repo := m.repo
	m.mu.Unlock()

	if repo != nil && completedStatus != "" {
		if err := repo.UpdateWorkflowStatus(ctx, run.sub.WorkflowID, completedStatus, &now); err != nil {
			slog.Error("update workflow status",
				"workflow_id", run.sub.WorkflowID,
				"status", completedStatus,
				"err", err)
		}
	}

	if m.audit != nil {
		m.audit.LogEvent(ctx, &extensions.AuditEvent{
			Timestamp:  now,
			EventType:  "WORKFLOW_" + run.status,
			WorkflowID: run.sub.WorkflowID,
		})
	}
}

func (m *Manager) handleExpiredLeases(ctx context.Context, now time.Time) {
	expired := m.registry.ReapExpiredLeases(now)
	for _, lease := range expired {
		if err := m.HandleTaskReport(ctx, &TaskReport{
			LeaseID:      lease.LeaseID,
			TaskID:       lease.TaskID,
			Status:       "FAILED",
			ErrorMessage: "worker lease expired",
		}); err != nil {
			slog.Error("handle expired lease",
				"task_id", lease.TaskID,
				"lease_id", lease.LeaseID,
				"err", err)
		}
	}
}

func nodeStateString(st graph.NodeState) string {
	switch st {
	case graph.StatePending:
		return "PENDING"
	case graph.StateReady:
		return "READY"
	case graph.StateRunning:
		return "RUNNING"
	case graph.StateCompleted:
		return "COMPLETED"
	case graph.StateCached:
		return "CACHED"
	case graph.StateFailed:
		return "FAILED"
	case graph.StateCancelled:
		return "CANCELLED"
	default:
		return "UNKNOWN"
	}
}

// Recover re-hydrates workflow DAGs and task states from persistent storage after a restart.
func (m *Manager) Recover(ctx context.Context) (int, error) {
	m.mu.RLock()
	repo := m.repo
	m.mu.RUnlock()
	if repo == nil {
		return 0, nil
	}

	workflows, checkpoints, err := repo.LoadAllWorkflows(ctx)
	if err != nil {
		return 0, fmt.Errorf("recover workflows: %w", err)
	}

	recovered := 0
	for i := range workflows {
		rec := &workflows[i]
		var sub WorkflowSubmission
		if err := json.Unmarshal([]byte(rec.RawSpecJSON), &sub); err != nil {
			continue
		}
		specs := make([]graph.NodeSpec, len(sub.Tasks))
		for i := range sub.Tasks {
			t := &sub.Tasks[i]
			specs[i] = graph.NodeSpec{
				ID:                  t.TaskID,
				Dependencies:        t.Dependencies,
				EstimatedDurationMs: t.EstimatedDurationMs,
				Priority:            t.Priority,
			}
		}
		dag, err := graph.BuildDAG(specs)
		if err != nil {
			continue
		}
		state, err := graph.NewExecutionState(dag)
		if err != nil {
			continue
		}

		tasks := make([]taskRuntime, len(sub.Tasks))
		for i := range sub.Tasks {
			tasks[i] = taskRuntime{spec: sub.Tasks[i]}
		}

		run := &workflowRun{
			sub:        sub,
			dag:        dag,
			state:      state,
			tasks:      tasks,
			artifacts:  make(map[string]map[string]string),
			status:     rec.Status,
			createdAt:  rec.CreatedAt,
			finishedAt: rec.FinishedAt,
		}

		// Replay checkpointed terminal tasks in topological order.
		cpByTask := make(map[string]TaskCheckpointAlias, len(checkpoints[rec.WorkflowID]))
		for _, cp := range checkpoints[rec.WorkflowID] {
			cpByTask[cp.TaskID] = cp
		}
		topo, err := dag.TopologicalSort()
		if err != nil {
			slog.Error("topological sort during recovery",
				"workflow_id", rec.WorkflowID,
				"err", err)
			continue
		}
		for _, nid := range topo {
			taskKey := dag.Key(nid)
			cp, ok := cpByTask[taskKey]
			if !ok {
				continue
			}
			run.tasks[nid].setAttempts(cp.Attempts)
			run.tasks[nid].recordError(cp.ErrorMessage)
			if len(cp.OutputArtifacts) > 0 {
				run.artifacts[taskKey] = cp.OutputArtifacts
			}
			switch cp.Status {
			case "COMPLETED", "CACHED":
				if _, err := state.MarkCompleted(nid, cp.Status == "CACHED"); err != nil {
					slog.Error("mark checkpoint completed during recovery",
						"workflow_id", rec.WorkflowID,
						"task_id", taskKey,
						"err", err)
				}
			case "FAILED":
				if _, err := state.MarkFailed(nid); err != nil {
					slog.Error("mark checkpoint failed during recovery",
						"workflow_id", rec.WorkflowID,
						"task_id", taskKey,
						"err", err)
				}
			}
		}

		m.mu.Lock()
		m.runs[sub.WorkflowID] = run
		if run.status == "RUNNING" {
			m.activeIDs = append(m.activeIDs, sub.WorkflowID)
		}
		m.mu.Unlock()
		recovered++
	}

	if recovered > 0 {
		m.TriggerDispatch()
	}
	return recovered, nil
}

type TaskCheckpointAlias = storage.TaskCheckpoint
