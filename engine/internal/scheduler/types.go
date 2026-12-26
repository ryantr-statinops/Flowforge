package scheduler

import (
	"encoding/json"
	"time"
)

// ResourceSpec describes hardware requirements for a task.
type ResourceSpec struct {
	MemoryMB    int64 `json:"memory_mb"`
	CPUCores    int32 `json:"cpu_cores"`
	GPURequired bool  `json:"gpu_required"`
}

// RetryPolicy controls task retry attempts.
type RetryPolicy struct {
	MaxAttempts       int     `json:"max_attempts"`
	BackoffInitialMs  int64   `json:"backoff_initial_ms"`
	BackoffMultiplier float64 `json:"backoff_multiplier"`
}

// CachePolicy controls content-addressed caching for a task.
type CachePolicy struct {
	KeyStrategy string `json:"key_strategy"`
	Enabled     bool   `json:"enabled"`
}

// TaskSubmission mirrors the TaskSpec JSON payload from the Python SDK.
type TaskSubmission struct {
	DependencyInputs    map[string]string `json:"dependency_inputs"`
	CachePolicy         CachePolicy       `json:"cache_policy"`
	ASTHash             string            `json:"ast_hash"`
	Operator            string            `json:"operator"`
	Entrypoint          string            `json:"entrypoint"`
	TaskID              string            `json:"task_id"`
	Params              json.RawMessage   `json:"params"`
	Dependencies        []string          `json:"dependencies"`
	Resources           ResourceSpec      `json:"resources"`
	RetryPolicy         RetryPolicy       `json:"retry_policy"`
	TimeoutSeconds      int               `json:"timeout_seconds"`
	EstimatedDurationMs int64             `json:"estimated_duration_ms"`
	Priority            int32             `json:"priority"`
	IsQualityGate       bool              `json:"is_quality_gate"`
}

// WorkflowMetadata carries optional ownership and partition context.
type WorkflowMetadata struct {
	Owner        string `json:"owner"`
	GitCommit    string `json:"git_commit,omitempty"`
	PartitionKey string `json:"partition_key,omitempty"`
}

// WorkflowSubmission mirrors the canonical WorkflowSpec JSON payload.
type WorkflowSubmission struct {
	Metadata         WorkflowMetadata `json:"metadata"`
	TraceID          string           `json:"trace_id,omitempty"`
	WorkflowID       string           `json:"workflow_id"`
	Name             string           `json:"name"`
	Version          string           `json:"version"`
	Tasks            []TaskSubmission `json:"tasks"`
	ConcurrencyLimit int              `json:"concurrency_limit"`
}

// TaskAssignment is pushed to a worker over gRPC when a task lease is granted.
type TaskAssignment struct {
	InputArtifacts        map[string]string `json:"input_artifacts,omitempty"`
	LeaseID               string            `json:"lease_id"`
	WorkflowID            string            `json:"workflow_id"`
	TaskID                string            `json:"task_id"`
	Entrypoint            string            `json:"entrypoint"`
	ParamsJSON            string            `json:"params_json"`
	PartitionKey          string            `json:"partition_key,omitempty"`
	TraceID               string            `json:"trace_id,omitempty"`
	LeaseExpirationUnixMs int64             `json:"lease_expiration_unix_ms"`
}

// TaskCancellationOrder asks a worker to stop a leased task.
type TaskCancellationOrder struct {
	LeaseID    string `json:"lease_id"`
	WorkflowID string `json:"workflow_id"`
	TaskID     string `json:"task_id"`
	TraceID    string `json:"trace_id,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

// TaskReport is sent by a worker when a leased task finishes or is preempted.
type TaskReport struct {
	OutputArtifacts map[string]string `json:"output_artifacts,omitempty"`
	WorkflowID      string            `json:"workflow_id,omitempty"`
	WorkerID        string            `json:"worker_id,omitempty"`
	LeaseID         string            `json:"lease_id"`
	TaskID          string            `json:"task_id"`
	TraceID         string            `json:"trace_id,omitempty"`
	Status          string            `json:"status"`
	ErrorMessage    string            `json:"error_message,omitempty"`
	ExecutionTimeMs int64             `json:"execution_time_ms"`
}

// TaskSnapshot represents the observable state of a task inside a workflow run.
type TaskSnapshot struct {
	TaskID       string          `json:"task_id"`
	Entrypoint   string          `json:"entrypoint,omitempty"`
	Status       string          `json:"status"`
	ErrorMessage string          `json:"error_message,omitempty"`
	Params       json.RawMessage `json:"params,omitempty"`
	Attempts     int             `json:"attempts"`
}

// WorkflowSnapshot represents the observable state of a workflow run.
type WorkflowSnapshot struct {
	WorkflowID   string         `json:"workflow_id"`
	Name         string         `json:"name"`
	Version      string         `json:"version"`
	PartitionKey string         `json:"partition_key,omitempty"`
	TraceID      string         `json:"trace_id,omitempty"`
	Status       string         `json:"status"`
	CreatedAt    time.Time      `json:"created_at"`
	FinishedAt   *time.Time     `json:"finished_at,omitempty"`
	Tasks        []TaskSnapshot `json:"tasks"`
}
