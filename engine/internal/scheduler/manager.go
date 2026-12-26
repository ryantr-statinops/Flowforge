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
	// ErrLeaseNotFound is returned when a task report references an unknown lease.
	ErrLeaseNotFound = errors.New("lease not found")
	// ErrLeaseMismatch is returned when a task report does not match its lease.
	ErrLeaseMismatch = errors.New("lease mismatch")
	// ErrInvalidWorkflowSubmission is returned when a workflow submission is invalid.
	ErrInvalidWorkflowSubmission = errors.New("invalid workflow submission")
)

type taskRuntime struct {
	errMsg   string
	spec     TaskSubmission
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

func (rt *taskRuntime) snapshot() (attempts int, errMessage string) {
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

const defaultMaxFinishedRuns = 1000

// Manager coordinates reactive in-memory DAG execution and worker task leasing.
type Manager struct {
	audit           extensions.AuditLogger
	cacheEval       CacheEvaluator
	repo            storage.Repository
	registry        *Registry
	runs            map[string]*workflowRun
	pending         map[string]struct{}
	retryTimers     map[string]*time.Timer
	activeIDs       map[string]struct{}
	dispatchCh      chan struct{}
	finishedIDs     []string
	leaseSeq        atomic.Uint64
	tasksDispatched atomic.Uint64
	tasksCompleted  atomic.Uint64
	tasksFailed     atomic.Uint64
	tasksCached     atomic.Uint64
	tasksRetried    atomic.Uint64
	leasesExpired   atomic.Uint64
	maxFinishedRuns int
	retryMu         sync.Mutex
	mu              sync.RWMutex
}

// NewManager creates a reactive Manager backed by the given Registry and AuditLogger.
func NewManager(registry *Registry, audit extensions.AuditLogger, cacheEval CacheEvaluator) *Manager {
	return &Manager{
		registry:        registry,
		audit:           audit,
		cacheEval:       cacheEval,
		runs:            make(map[string]*workflowRun),
		pending:         make(map[string]struct{}),
		retryTimers:     make(map[string]*time.Timer),
		activeIDs:       make(map[string]struct{}),
		dispatchCh:      make(chan struct{}, 1024),
		maxFinishedRuns: defaultMaxFinishedRuns,
	}
}

func (m *Manager) markFinishedLocked(workflowID string) {
	delete(m.activeIDs, workflowID)
	for _, finishedID := range m.finishedIDs {
		if finishedID == workflowID {
			return
		}
	}
	m.finishedIDs = append(m.finishedIDs, workflowID)
	limit := m.maxFinishedRuns
	if limit <= 0 {
		limit = defaultMaxFinishedRuns
	}
	for len(m.finishedIDs) > limit {
		oldest := m.finishedIDs[0]
		m.finishedIDs = m.finishedIDs[1:]
		delete(m.runs, oldest)
	}
}

// SetRepository attaches a durable storage repository for checkpointing and recovery.
func (m *Manager) SetRepository(repo storage.Repository) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.repo = repo
}

func (m *Manager) repository() storage.Repository {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.repo
}

func cloneWorkflowSubmission(sub *WorkflowSubmission) *WorkflowSubmission {
	if sub == nil {
		return nil
	}
	clone := *sub
	if sub.Tasks != nil {
		clone.Tasks = make([]TaskSubmission, len(sub.Tasks))
		for i := range sub.Tasks {
			task := &sub.Tasks[i]
			copied := *task
			if task.Dependencies != nil {
				copied.Dependencies = append([]string(nil), task.Dependencies...)
			}
			if task.DependencyInputs != nil {
				copied.DependencyInputs = make(map[string]string, len(task.DependencyInputs))
				for key, value := range task.DependencyInputs {
					copied.DependencyInputs[key] = value
				}
			}
			if task.Params != nil {
				copied.Params = append(json.RawMessage(nil), task.Params...)
			}
			clone.Tasks[i] = copied
		}
	}
	return &clone
}

func validateWorkflowSubmission(sub *WorkflowSubmission) error {
	if sub == nil {
		return fmt.Errorf("submit workflow: nil submission")
	}
	if sub.ConcurrencyLimit < 0 {
		return fmt.Errorf("submit workflow %q: %w", sub.WorkflowID, ErrInvalidWorkflowSubmission)
	}
	for i := range sub.Tasks {
		task := &sub.Tasks[i]
		if task.Resources.CPUCores < 0 || task.Resources.MemoryMB < 0 {
			return fmt.Errorf("submit workflow %q task %q resources: %w", sub.WorkflowID, task.TaskID, ErrInvalidWorkflowSubmission)
		}
		if task.RetryPolicy.BackoffInitialMs < 0 {
			return fmt.Errorf("submit workflow %q task %q retry policy: %w", sub.WorkflowID, task.TaskID, ErrInvalidWorkflowSubmission)
		}
		if task.TimeoutSeconds < 0 || task.EstimatedDurationMs < 0 {
			return fmt.Errorf("submit workflow %q task %q timing: %w", sub.WorkflowID, task.TaskID, ErrInvalidWorkflowSubmission)
		}
		if task.Operator != "" && task.Operator != "python_function" {
			return fmt.Errorf("submit workflow %q task %q operator %q: %w", sub.WorkflowID, task.TaskID, task.Operator, ErrInvalidWorkflowSubmission)
		}
		dependencies := make(map[string]struct{}, len(task.Dependencies))
		for _, dependency := range task.Dependencies {
			dependencies[dependency] = struct{}{}
		}
		for input, dependency := range task.DependencyInputs {
			if input == "" {
				return fmt.Errorf("submit workflow %q task %q dependency input name: %w", sub.WorkflowID, task.TaskID, ErrInvalidWorkflowSubmission)
			}
			if _, ok := dependencies[dependency]; !ok {
				return fmt.Errorf("submit workflow %q task %q dependency input %q: %w", sub.WorkflowID, task.TaskID, input, ErrInvalidWorkflowSubmission)
			}
		}
	}
	return nil
}

func normalizeTaskSubmission(task *TaskSubmission) {
	if task.RetryPolicy.MaxAttempts <= 0 {
		task.RetryPolicy.MaxAttempts = 1
	}
	if task.IsQualityGate {
		task.RetryPolicy.MaxAttempts = 1
	}
	if task.RetryPolicy.BackoffInitialMs <= 0 {
		task.RetryPolicy.BackoffInitialMs = 1000
	}
	if task.RetryPolicy.BackoffMultiplier < 1 {
		task.RetryPolicy.BackoffMultiplier = 2
	}
}

// SubmitWorkflow validates the DAG, builds its ExecutionState, and triggers immediate dispatch.
func (m *Manager) SubmitWorkflow(ctx context.Context, sub *WorkflowSubmission) (string, error) {
	if sub == nil {
		return "", fmt.Errorf("submit workflow: %w", ErrInvalidWorkflowSubmission)
	}
	submission := cloneWorkflowSubmission(sub)
	if submission.WorkflowID == "" {
		submission.WorkflowID = fmt.Sprintf("wf_%s_%d", submission.Name, time.Now().UnixNano())
	}
	if !ValidTraceID(submission.TraceID) {
		submission.TraceID = TraceIDFromContext(ctx)
	}
	submission.TraceID = NormalizeTraceID(submission.TraceID)
	if err := validateWorkflowSubmission(submission); err != nil {
		return "", err
	}
	for i := range submission.Tasks {
		normalizeTaskSubmission(&submission.Tasks[i])
	}

	specs := make([]graph.NodeSpec, len(submission.Tasks))
	for i := range submission.Tasks {
		t := &submission.Tasks[i]
		specs[i] = graph.NodeSpec{
			ID:                  t.TaskID,
			Dependencies:        t.Dependencies,
			EstimatedDurationMs: t.EstimatedDurationMs,
			Priority:            t.Priority,
		}
	}

	dag, err := graph.BuildDAG(specs)
	if err != nil {
		return "", fmt.Errorf("submit workflow %q: %w", submission.WorkflowID, err)
	}
	state, err := graph.NewExecutionState(dag)
	if err != nil {
		return "", fmt.Errorf("submit workflow %q: %w", submission.WorkflowID, err)
	}

	tasks := make([]taskRuntime, len(submission.Tasks))
	for i := range submission.Tasks {
		tasks[i] = taskRuntime{spec: submission.Tasks[i]}
	}

	run := &workflowRun{
		sub:       *submission,
		dag:       dag,
		state:     state,
		tasks:     tasks,
		artifacts: make(map[string]map[string]string),
		status:    "RUNNING",
		createdAt: time.Now(),
	}

	m.mu.Lock()
	if m.pending == nil {
		m.pending = make(map[string]struct{})
	}
	if _, exists := m.runs[submission.WorkflowID]; exists {
		m.mu.Unlock()
		return "", fmt.Errorf("submit workflow %q: %w", submission.WorkflowID, ErrDuplicateWorkflow)
	}
	if _, exists := m.pending[submission.WorkflowID]; exists {
		m.mu.Unlock()
		return "", fmt.Errorf("submit workflow %q: %w", submission.WorkflowID, ErrDuplicateWorkflow)
	}
	m.pending[submission.WorkflowID] = struct{}{}
	repo := m.repo
	m.mu.Unlock()

	cancelPending := func() {
		m.mu.Lock()
		delete(m.pending, submission.WorkflowID)
		m.mu.Unlock()
	}

	if repo != nil {
		rawSpec, err := json.Marshal(submission)
		if err != nil {
			cancelPending()
			return "", fmt.Errorf("marshal workflow %q: %w", submission.WorkflowID, err)
		}
		if err := repo.SaveWorkflow(ctx, &storage.WorkflowRecord{
			WorkflowID:   submission.WorkflowID,
			Name:         submission.Name,
			Version:      submission.Version,
			PartitionKey: submission.Metadata.PartitionKey,
			Status:       "RUNNING",
			RawSpecJSON:  string(rawSpec),
			CreatedAt:    run.createdAt,
		}); err != nil {
			cancelPending()
			return "", fmt.Errorf("persist workflow %q: %w", submission.WorkflowID, err)
		}
	}

	m.mu.Lock()
	delete(m.pending, submission.WorkflowID)
	if _, exists := m.runs[submission.WorkflowID]; exists {
		m.mu.Unlock()
		return "", fmt.Errorf("submit workflow %q: %w", submission.WorkflowID, ErrDuplicateWorkflow)
	}
	m.runs[submission.WorkflowID] = run
	if m.activeIDs == nil {
		m.activeIDs = make(map[string]struct{})
	}
	m.activeIDs[submission.WorkflowID] = struct{}{}
	m.mu.Unlock()

	if m.audit != nil {
		m.audit.LogEvent(ctx, &extensions.AuditEvent{
			Timestamp:  time.Now(),
			EventType:  "WORKFLOW_SUBMITTED",
			WorkflowID: submission.WorkflowID,
			Detail:     submission.Name,
		})
	}

	if run.state.IsDone() {
		m.checkWorkflowCompletion(ctx, run)
	}
	m.TriggerDispatch()
	return submission.WorkflowID, nil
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
	for id := range m.activeIDs {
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
							"trace_id", run.sub.TraceID,
							"task_id", taskRT.spec.TaskID,
							"error", err)
					} else {
						if repo := m.repository(); repo != nil {
							attempts, errMessage := taskRT.snapshot()
							if err := repo.SaveTaskCheckpoint(ctx, &storage.TaskCheckpoint{
								WorkflowID:      run.sub.WorkflowID,
								TaskID:          taskRT.spec.TaskID,
								Status:          "CACHED",
								Attempts:        attempts,
								ErrorMessage:    errMessage,
								OutputArtifacts: outputs,
							}); err != nil {
								slog.Error("save cache-hit checkpoint",
									"workflow_id", run.sub.WorkflowID,
									"trace_id", run.sub.TraceID,
									"task_id", taskRT.spec.TaskID,
									"error", err)
							}
						}
						m.tasksCached.Add(1)
						m.checkWorkflowCompletion(ctx, run)
					}
					continue
				}
			}

			if run.sub.ConcurrencyLimit > 0 && m.registry.ActiveLeaseCount(run.sub.WorkflowID) >= run.sub.ConcurrencyLimit {
				if err := m.requeuePoppedNode(run, nodeID); err != nil {
					slog.Error("requeue popped node at workflow concurrency limit",
						"workflow_id", run.sub.WorkflowID,
						"trace_id", run.sub.TraceID,
						"node_id", nodeID,
						"error", err)
				}
				break
			}

			leaseID := "lease_" + strconv.FormatUint(m.leaseSeq.Add(1), 10)
			lease := &Lease{
				LeaseID:    leaseID,
				WorkflowID: run.sub.WorkflowID,
				TaskID:     taskRT.spec.TaskID,
				TraceID:    run.sub.TraceID,
				NodeID:     nodeID,
			}
			if taskRT.spec.TimeoutSeconds > 0 {
				lease.ExpiresAt = time.Now().Add(time.Duration(taskRT.spec.TimeoutSeconds) * time.Second)
			}

			worker, acquired := m.registry.AcquireWorker(lease, taskRT.spec.Resources)
			if !acquired {
				// PopReady moved the node to RUNNING. Return it to READY and stop
				// this pass; a later trigger can dispatch it to a suitable worker.
				if err := m.requeuePoppedNode(run, nodeID); err != nil {
					slog.Error("requeue popped node",
						"workflow_id", run.sub.WorkflowID,
						"trace_id", run.sub.TraceID,
						"node_id", nodeID,
						"error", err)
				}
				break
			}

			assignment := TaskAssignment{
				LeaseID:               leaseID,
				WorkflowID:            run.sub.WorkflowID,
				TaskID:                taskRT.spec.TaskID,
				Entrypoint:            taskRT.spec.Entrypoint,
				ParamsJSON:            string(taskRT.spec.Params),
				PartitionKey:          run.sub.Metadata.PartitionKey,
				TraceID:               run.sub.TraceID,
				InputArtifacts:        inputArts,
				LeaseExpirationUnixMs: lease.ExpiresAt.UnixMilli(),
			}

			if err := worker.PushAssignment(assignment); err != nil {
				if _, released := m.registry.ReleaseLease(leaseID); !released {
					slog.Error("release lease after assignment push failure",
						"workflow_id", run.sub.WorkflowID,
						"trace_id", run.sub.TraceID,
						"task_id", taskRT.spec.TaskID,
						"lease_id", leaseID)
				}
				if requeueErr := m.requeuePoppedNode(run, nodeID); requeueErr != nil {
					slog.Error("requeue popped node after push failure",
						"workflow_id", run.sub.WorkflowID,
						"trace_id", run.sub.TraceID,
						"node_id", nodeID,
						"error", requeueErr)
				}
				// Do not retry the just-requeued node in this pass; doing so would
				// spin if the worker stream remains unavailable.
				break
			}
			taskRT.incrementAttempts()
			dispatched++
			m.tasksDispatched.Add(1)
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
	return m.handleTaskReport(ctx, report, nil, false)
}

// HandlePreemptedLease requeues a task whose worker session has already been
// removed from the registry (for example after a gRPC stream disconnect).
func (m *Manager) HandlePreemptedLease(ctx context.Context, lease *Lease) error {
	if lease == nil {
		return fmt.Errorf("handle preempted lease: %w", ErrLeaseMismatch)
	}
	cp := *lease
	report := &TaskReport{
		LeaseID:      cp.LeaseID,
		WorkflowID:   cp.WorkflowID,
		WorkerID:     cp.WorkerID,
		TaskID:       cp.TaskID,
		Status:       "PREEMPTED",
		ErrorMessage: "worker disconnected",
	}
	return m.handleTaskReport(ctx, report, &cp, true)
}

func (m *Manager) handleExpiredLease(ctx context.Context, lease *Lease) error {
	if lease == nil {
		return fmt.Errorf("handle expired lease: %w", ErrLeaseMismatch)
	}
	m.leasesExpired.Add(1)
	cp := *lease
	errorMessage := "worker lease expired"
	if cp.TimedOut {
		errorMessage = "task timed out"
	}
	report := &TaskReport{
		LeaseID:      cp.LeaseID,
		WorkflowID:   cp.WorkflowID,
		WorkerID:     cp.WorkerID,
		TaskID:       cp.TaskID,
		Status:       "FAILED",
		ErrorMessage: errorMessage,
	}
	return m.handleTaskReport(ctx, report, &cp, true)
}

func (m *Manager) handleTaskReport(
	ctx context.Context,
	report *TaskReport,
	leaseSnapshot *Lease,
	leaseAlreadyReleased bool,
) error {
	if report == nil {
		return fmt.Errorf("handle task report: nil report")
	}

	lease := leaseSnapshot
	if lease == nil {
		if report.LeaseID == "" {
			return fmt.Errorf("handle task report %q: %w", report.TaskID, ErrLeaseNotFound)
		}
		found, ok := m.registry.LeaseByID(report.LeaseID)
		if !ok {
			return m.handleUnknownLeaseReport(report)
		}
		lease = found
	}
	if report.TaskID != "" && report.TaskID != lease.TaskID {
		return fmt.Errorf("handle task report %q for lease %q: %w", report.TaskID, lease.LeaseID, ErrLeaseMismatch)
	}
	if report.WorkflowID != "" && report.WorkflowID != lease.WorkflowID {
		return fmt.Errorf("handle task report for workflow %q with lease %q: %w", report.WorkflowID, lease.LeaseID, ErrLeaseMismatch)
	}
	if report.WorkerID != "" && report.WorkerID != lease.WorkerID {
		return fmt.Errorf("handle task report from worker %q with lease %q: %w", report.WorkerID, lease.LeaseID, ErrLeaseMismatch)
	}
	taskID := lease.TaskID

	m.mu.RLock()
	targetRun := m.runs[lease.WorkflowID]
	m.mu.RUnlock()
	if targetRun == nil {
		if !leaseAlreadyReleased {
			m.registry.ReleaseLease(lease.LeaseID)
		}
		return fmt.Errorf("handle task report %q: %w", taskID, ErrWorkflowNotFound)
	}
	if int(lease.NodeID) >= len(targetRun.tasks) {
		if !leaseAlreadyReleased {
			m.registry.ReleaseLease(lease.LeaseID)
		}
		return fmt.Errorf("handle task report %q for lease %q: %w", taskID, lease.LeaseID, ErrLeaseMismatch)
	}

	if !ValidTraceID(report.TraceID) {
		report.TraceID = targetRun.sub.TraceID
	}

	nodeID := lease.NodeID
	taskRT := &targetRun.tasks[nodeID]
	if !leaseAlreadyReleased {
		m.registry.ReleaseLease(lease.LeaseID)
	}

	m.mu.RLock()
	runStatus := targetRun.status
	m.mu.RUnlock()
	if runStatus != "RUNNING" {
		return nil
	}

	nodeStatus, err := targetRun.state.NodeStatus(nodeID)
	if err != nil {
		return fmt.Errorf("read task state for report %q: %w", taskID, err)
	}
	switch nodeStatus {
	case graph.StateCompleted, graph.StateCached, graph.StateFailed, graph.StateCancelled:
		return nil
	case graph.StateRunning:
	default:
		return fmt.Errorf("handle task report %q from state %d: %w", taskID, nodeStatus, graph.ErrInvalidTransition)
	}

	switch report.Status {
	case "SUCCESS":
		if len(report.OutputArtifacts) > 0 {
			m.mu.Lock()
			targetRun.artifacts[taskID] = report.OutputArtifacts
			m.mu.Unlock()
		}
		if m.cacheEval != nil && taskRT.spec.CachePolicy.Enabled {
			upArts := m.collectUpstreamArtifacts(targetRun, taskRT.spec.Dependencies)
			m.cacheEval.Record(&taskRT.spec, upArts, report.OutputArtifacts)
		}
		if _, err := targetRun.state.MarkCompleted(nodeID, false); err != nil {
			if errors.Is(err, graph.ErrInvalidTransition) {
				return nil
			}
			return fmt.Errorf("mark completed: %w", err)
		}
		m.tasksCompleted.Add(1)
	case "PREEMPTED":
		if err := targetRun.state.Requeue(nodeID); err != nil {
			if errors.Is(err, graph.ErrInvalidTransition) {
				return nil
			}
			return fmt.Errorf("requeue preempted task: %w", err)
		}
		if m.audit != nil {
			m.audit.LogEvent(ctx, &extensions.AuditEvent{
				Timestamp:  time.Now(),
				EventType:  "TASK_PREEMPTED",
				WorkflowID: targetRun.sub.WorkflowID,
				TaskID:     taskID,
			})
		}
		m.TriggerDispatch()
		return nil
	default:
		taskRT.recordError(report.ErrorMessage)
		attempts, _ := taskRT.snapshot()
		if shouldRetry(&taskRT.spec, attempts) {
			if repo := m.repository(); repo != nil {
				if err := repo.SaveTaskCheckpoint(ctx, &storage.TaskCheckpoint{
					WorkflowID:      targetRun.sub.WorkflowID,
					TaskID:          taskID,
					Status:          "RUNNING",
					Attempts:        attempts,
					ErrorMessage:    report.ErrorMessage,
					OutputArtifacts: report.OutputArtifacts,
				}); err != nil {
					return fmt.Errorf("save retry checkpoint: %w", err)
				}
			}
			m.tasksRetried.Add(1)
			m.scheduleRetry(targetRun, nodeID, retryBackoff(taskRT.spec.RetryPolicy, attempts))
			return nil
		}
		if _, err := targetRun.state.MarkFailed(nodeID); err != nil {
			if errors.Is(err, graph.ErrInvalidTransition) {
				return nil
			}
			return fmt.Errorf("mark failed: %w", err)
		}
		m.tasksFailed.Add(1)
	}

	if repo := m.repository(); repo != nil {
		st := "COMPLETED"
		if report.Status != "SUCCESS" {
			st = "FAILED"
		}
		attempts, errMessage := taskRT.snapshot()
		if err := repo.SaveTaskCheckpoint(ctx, &storage.TaskCheckpoint{
			WorkflowID:      targetRun.sub.WorkflowID,
			TaskID:          taskID,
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

func (m *Manager) handleUnknownLeaseReport(report *TaskReport) error {
	if m.isTerminalReport(report) {
		return nil
	}
	return fmt.Errorf("handle task report %q lease %q: %w", report.TaskID, report.LeaseID, ErrLeaseNotFound)
}

func (m *Manager) isTerminalReport(report *TaskReport) bool {
	if report.TaskID == "" {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if report.WorkflowID != "" {
		run := m.runs[report.WorkflowID]
		if run == nil || run.dag == nil || run.state == nil {
			return false
		}
		id, ok := run.dag.Lookup(report.TaskID)
		if !ok {
			return false
		}
		st, err := run.state.NodeStatus(id)
		return err == nil && isTerminalNodeState(st)
	}
	found := false
	for _, run := range m.runs {
		if run == nil || run.dag == nil || run.state == nil {
			continue
		}
		id, ok := run.dag.Lookup(report.TaskID)
		if !ok {
			continue
		}
		found = true
		st, err := run.state.NodeStatus(id)
		if err != nil || !isTerminalNodeState(st) {
			return false
		}
	}
	return found
}

func isTerminalNodeState(st graph.NodeState) bool {
	switch st {
	case graph.StateCompleted, graph.StateCached, graph.StateFailed, graph.StateCancelled:
		return true
	default:
		return false
	}
}

// CancelWorkflow cancels an active workflow, notifies leased workers
// (best-effort), releases their leases, and persists the terminal status.
func (m *Manager) CancelWorkflow(ctx context.Context, workflowID string) error {
	m.mu.Lock()
	run, ok := m.runs[workflowID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("cancel workflow %q: %w", workflowID, ErrWorkflowNotFound)
	}
	if run.status != "RUNNING" {
		m.mu.Unlock()
		return nil
	}
	now := time.Now()
	run.cancelled = true
	run.status = "CANCELLED"
	run.finishedAt = &now
	m.markFinishedLocked(workflowID)
	repo := m.repo
	m.mu.Unlock()

	if run.state != nil {
		run.state.CancelAll()
	}
	m.stopRetryTimersForWorkflow(workflowID)

	for _, lease := range m.registry.LeasesByWorkflow(workflowID) {
		if worker, exists := m.registry.WorkerByID(lease.WorkerID); exists && worker.PushCancellation != nil {
			order := TaskCancellationOrder{
				LeaseID:    lease.LeaseID,
				WorkflowID: lease.WorkflowID,
				TaskID:     lease.TaskID,
				TraceID:    run.sub.TraceID,
				Reason:     "workflow cancelled",
			}
			if err := worker.PushCancellation(order); err != nil {
				slog.Error("send task cancellation",
					"workflow_id", workflowID,
					"trace_id", run.sub.TraceID,
					"task_id", lease.TaskID,
					"lease_id", lease.LeaseID,
					"error", err)
			}
		}
		m.registry.ReleaseLease(lease.LeaseID)
	}

	if repo != nil {
		if err := repo.UpdateWorkflowStatus(ctx, workflowID, "CANCELLED", &now); err != nil {
			slog.Error("persist cancelled workflow status",
				"workflow_id", workflowID,
				"trace_id", run.sub.TraceID,
				"error", err)
		}
	}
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
			slog.Error("read node status", "workflow_id", run.sub.WorkflowID, "node_id", i, "error", err)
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
		TraceID:      run.sub.TraceID,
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
		m.markFinishedLocked(run.sub.WorkflowID)
	}
	repo := m.repo
	m.mu.Unlock()

	if completedStatus == "" {
		return
	}
	if repo != nil {
		if err := repo.UpdateWorkflowStatus(ctx, run.sub.WorkflowID, completedStatus, &now); err != nil {
			slog.Error("update workflow status",
				"workflow_id", run.sub.WorkflowID,
				"status", completedStatus,
				"error", err)
		}
	}

	if m.audit != nil {
		m.audit.LogEvent(ctx, &extensions.AuditEvent{
			Timestamp:  now,
			EventType:  "WORKFLOW_" + completedStatus,
			WorkflowID: run.sub.WorkflowID,
		})
	}
}

func shouldRetry(spec *TaskSubmission, attempts int) bool {
	if spec.IsQualityGate {
		return false
	}
	maxAttempts := spec.RetryPolicy.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	return attempts < maxAttempts
}

func retryKey(workflowID string, nodeID graph.NodeID) string {
	return fmt.Sprintf("%s|%d", workflowID, nodeID)
}

func retryBackoff(policy RetryPolicy, attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	initialMs := policy.BackoffInitialMs
	if initialMs <= 0 {
		initialMs = 1000
	}
	multiplier := policy.BackoffMultiplier
	if multiplier < 1 {
		multiplier = 2
	}
	delay := time.Duration(initialMs) * time.Millisecond
	const maxBackoff = 30 * time.Second
	for i := 1; i < attempts; i++ {
		delay = time.Duration(float64(delay) * multiplier)
		if delay >= maxBackoff {
			return maxBackoff
		}
	}
	if delay > maxBackoff {
		return maxBackoff
	}
	return delay
}

func (m *Manager) scheduleRetry(run *workflowRun, nodeID graph.NodeID, delay time.Duration) {
	if run == nil {
		return
	}
	key := retryKey(run.sub.WorkflowID, nodeID)
	m.retryMu.Lock()
	if m.retryTimers == nil {
		m.retryTimers = make(map[string]*time.Timer)
	}
	if existing, ok := m.retryTimers[key]; ok {
		existing.Stop()
	}
	m.retryTimers[key] = time.AfterFunc(delay, func() {
		m.retryDue(run, nodeID, key)
	})
	m.retryMu.Unlock()
}

func (m *Manager) retryDue(run *workflowRun, nodeID graph.NodeID, key string) {
	m.retryMu.Lock()
	delete(m.retryTimers, key)
	m.retryMu.Unlock()

	m.mu.RLock()
	active := run != nil && m.runs[run.sub.WorkflowID] == run && run.status == "RUNNING"
	m.mu.RUnlock()
	if !active {
		return
	}
	if err := run.state.Requeue(nodeID); err != nil {
		if !errors.Is(err, graph.ErrInvalidTransition) {
			slog.Error("requeue task after retry backoff",
				"workflow_id", run.sub.WorkflowID,
				"trace_id", run.sub.TraceID,
				"node_id", nodeID,
				"error", err)
		}
		return
	}
	m.TriggerDispatch()
}

func (m *Manager) stopRetryTimersForWorkflow(workflowID string) {
	prefix := workflowID + "|"
	m.retryMu.Lock()
	defer m.retryMu.Unlock()
	for key, timer := range m.retryTimers {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			timer.Stop()
			delete(m.retryTimers, key)
		}
	}
}

func (m *Manager) handleExpiredLeases(ctx context.Context, now time.Time) {
	expired := m.registry.ReapExpiredLeases(now)
	for _, lease := range expired {
		if err := m.handleExpiredLease(ctx, lease); err != nil {
			slog.Error("handle expired lease",
				"workflow_id", lease.WorkflowID,
				"trace_id", m.traceIDForWorkflow(lease.WorkflowID),
				"task_id", lease.TaskID,
				"lease_id", lease.LeaseID,
				"error", err)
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
			slog.Error("unmarshal workflow during recovery",
				"workflow_id", rec.WorkflowID,
				"error", err)
			continue
		}
		sub.TraceID = NormalizeTraceID(sub.TraceID)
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
			slog.Error("build workflow DAG during recovery",
				"workflow_id", rec.WorkflowID,
				"error", err)
			continue
		}
		state, err := graph.NewExecutionState(dag)
		if err != nil {
			slog.Error("build execution state during recovery",
				"workflow_id", rec.WorkflowID,
				"error", err)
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
				"error", err)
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
						"error", err)
				}
			case "FAILED":
				if _, err := state.MarkFailed(nid); err != nil {
					slog.Error("mark checkpoint failed during recovery",
						"workflow_id", rec.WorkflowID,
						"task_id", taskKey,
						"error", err)
				}
			}
		}

		if run.status == "" {
			run.status = "RUNNING"
		}
		if state.IsDone() && (rec.Status == "" || rec.Status == "RUNNING") {
			if state.HasFailures() {
				run.status = "FAILED"
			} else {
				run.status = "COMPLETED"
			}
			if run.finishedAt == nil {
				now := time.Now()
				run.finishedAt = &now
			}
		}
		m.mu.Lock()
		if _, exists := m.runs[sub.WorkflowID]; !exists {
			m.runs[sub.WorkflowID] = run
			if run.status == "RUNNING" {
				if m.activeIDs == nil {
					m.activeIDs = make(map[string]struct{})
				}
				m.activeIDs[sub.WorkflowID] = struct{}{}
				recovered++
			} else {
				// Terminal runs stay queryable after restart but are never
				// re-activated or dispatched again.
				m.markFinishedLocked(sub.WorkflowID)
			}
		}
		m.mu.Unlock()
	}

	if recovered > 0 {
		m.TriggerDispatch()
	}
	return recovered, nil
}

type TaskCheckpointAlias = storage.TaskCheckpoint
