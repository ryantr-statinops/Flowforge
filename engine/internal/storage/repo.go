package storage

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// WorkflowRecord is the persistent checkpoint of a workflow run.
type WorkflowRecord struct {
	WorkflowID   string     `json:"workflow_id"`
	Name         string     `json:"name"`
	Version      string     `json:"version"`
	PartitionKey string     `json:"partition_key,omitempty"`
	Status       string     `json:"status"`
	RawSpecJSON  string     `json:"raw_spec_json"`
	CreatedAt    time.Time  `json:"created_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
}

// TaskCheckpoint records a durable task state transition.
type TaskCheckpoint struct {
	WorkflowID      string            `json:"workflow_id"`
	TaskID          string            `json:"task_id"`
	Status          string            `json:"status"`
	MerkleHash      string            `json:"merkle_hash,omitempty"`
	Attempts        int               `json:"attempts"`
	ErrorMessage    string            `json:"error_message,omitempty"`
	OutputArtifacts map[string]string `json:"output_artifacts,omitempty"`
}

// Repository defines the persistence contract for workflow state and recovery.
type Repository interface {
	SaveWorkflow(ctx context.Context, rec WorkflowRecord) error
	UpdateWorkflowStatus(ctx context.Context, workflowID, status string, finishedAt *time.Time) error
	SaveTaskCheckpoint(ctx context.Context, cp TaskCheckpoint) error
	LoadAllWorkflows(ctx context.Context) ([]WorkflowRecord, map[string][]TaskCheckpoint, error)
}

type walEntry struct {
	Kind       string          `json:"kind"` // "workflow", "workflow_status", "task"
	Workflow   *WorkflowRecord `json:"workflow,omitempty"`
	WorkflowID string          `json:"workflow_id,omitempty"`
	Status     string          `json:"status,omitempty"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
	Task       *TaskCheckpoint `json:"task,omitempty"`
}

// FileWALStore provides a zero-CGo, crash-safe append-only WAL for standalone Coordinator mode.
type FileWALStore struct {
	mu   sync.Mutex
	path string
}

// NewFileWALStore creates or opens a WAL file at path.
func NewFileWALStore(path string) (*FileWALStore, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create wal dir: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open wal file: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("close wal file: %w", err)
	}
	return &FileWALStore{path: path}, nil
}

// SaveWorkflow appends a workflow creation record to the WAL.
func (s *FileWALStore) SaveWorkflow(_ context.Context, rec WorkflowRecord) error {
	return s.append(walEntry{Kind: "workflow", Workflow: &rec})
}

// UpdateWorkflowStatus appends a workflow status transition to the WAL.
func (s *FileWALStore) UpdateWorkflowStatus(_ context.Context, workflowID, status string, finishedAt *time.Time) error {
	return s.append(walEntry{
		Kind:       "workflow_status",
		WorkflowID: workflowID,
		Status:     status,
		FinishedAt: finishedAt,
	})
}

// SaveTaskCheckpoint appends a task state transition to the WAL.
func (s *FileWALStore) SaveTaskCheckpoint(_ context.Context, cp TaskCheckpoint) error {
	return s.append(walEntry{Kind: "task", Task: &cp})
}

// LoadAllWorkflows replays the WAL to reconstruct the latest state of all workflows and tasks.
func (s *FileWALStore) LoadAllWorkflows(_ context.Context) (workflows []WorkflowRecord, checkpoints map[string][]TaskCheckpoint, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	f, err := os.Open(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, map[string][]TaskCheckpoint{}, nil
		}
		return nil, nil, fmt.Errorf("open wal for replay: %w", err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("close wal for replay: %w", closeErr)
		}
	}()

	wfMap := make(map[string]WorkflowRecord)
	wfOrder := make([]string, 0)
	taskMap := make(map[string]map[string]TaskCheckpoint)

	scanner := bufio.NewScanner(f)
	// Allow large workflow JSON specs (up to 4MB per line).
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var entry walEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			continue
		}
		switch entry.Kind {
		case "workflow":
			if entry.Workflow != nil {
				if _, exists := wfMap[entry.Workflow.WorkflowID]; !exists {
					wfOrder = append(wfOrder, entry.Workflow.WorkflowID)
				}
				wfMap[entry.Workflow.WorkflowID] = *entry.Workflow
			}
		case "workflow_status":
			if wf, exists := wfMap[entry.WorkflowID]; exists {
				wf.Status = entry.Status
				wf.FinishedAt = entry.FinishedAt
				wfMap[entry.WorkflowID] = wf
			}
		case "task":
			if entry.Task != nil {
				if taskMap[entry.Task.WorkflowID] == nil {
					taskMap[entry.Task.WorkflowID] = make(map[string]TaskCheckpoint)
				}
				taskMap[entry.Task.WorkflowID][entry.Task.TaskID] = *entry.Task
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, fmt.Errorf("scan wal: %w", err)
	}

	workflows = make([]WorkflowRecord, 0, len(wfOrder))
	checkpoints = make(map[string][]TaskCheckpoint, len(wfOrder))
	for _, id := range wfOrder {
		workflows = append(workflows, wfMap[id])
		for _, cp := range taskMap[id] {
			checkpoints[id] = append(checkpoints[id], cp)
		}
	}
	return workflows, checkpoints, nil
}

func (s *FileWALStore) append(entry walEntry) (err error) {
	data, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal wal entry: %w", err)
	}
	data = append(data, '\n')

	s.mu.Lock()
	defer s.mu.Unlock()

	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open wal append: %w", err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("close wal append: %w", closeErr)
		}
	}()

	if _, err := f.Write(data); err != nil {
		return fmt.Errorf("write wal entry: %w", err)
	}
	return f.Sync()
}
