package scheduler

import (
	"encoding/json"
	"time"
)

// ResourceSpec describes hardware requirements for a task.
type ResourceSpec struct {
	CPUCores    int32 `json:"cpu_cores"`
	MemoryMB    int64 `json:"memory_mb"`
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
	Enabled     bool   `json:"enabled"`
	KeyStrategy string `json:"key_strategy"`
}

// TaskSubmission mirrors the TaskSpec JSON payload from the Python SDK.
type TaskSubmission struct {
	TaskID              string            `json:"task_id"`
	Operator            string            `json:"operator"`
	Entrypoint          string            `json:"entrypoint"`
	Params              json.RawMessage   `json:"params"`
	Dependencies        []string          `json:"dependencies"`
	DependencyInputs    map[string]string `json:"dependency_inputs"`
	ASTHash             string            `json:"ast_hash"`
	Resources           ResourceSpec      `json:"resources"`
	CachePolicy         CachePolicy       `json:"cache_policy"`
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
	WorkflowID       string           `json:"workflow_id"`
	Name             string           `json:"name"`
	Version          string           `json:"version"`
	Metadata         WorkflowMetadata `json:"metadata"`
	ConcurrencyLimit int              `json:"concurrency_limit"`
	Tasks            []TaskSubmission `json:"tasks"`
}

// TaskAssignment is pushed to a worker over gRPC when a task lease is granted.
type TaskAssignment struct {
	LeaseID               string            `json:"lease_id"`
	WorkflowID            string            `json:"workflow_id"`
	TaskID                string            `json:"task_id"`
	Entrypoint            string            `json:"entrypoint"`
	ParamsJSON            string            `json:"params_json"`
	PartitionKey          string            `json:"partition_key,omitempty"`
	InputArtifacts        map[string]string `json:"input_artifacts,omitempty"`
	LeaseExpirationUnixMs int64             `json:"lease_expiration_unix_ms"`
}

// TaskReport is sent by a worker when a leased task finishes or is preempted.
type TaskReport struct {
	LeaseID         string            `json:"lease_id"`
	TaskID          string            `json:"task_id"`
	Status          string            `json:"status"` // "SUCCESS", "FAILED", "PREEMPTED"
	ErrorMessage    string            `json:"error_message,omitempty"`
	ExecutionTimeMs int64             `json:"execution_time_ms"`
	OutputArtifacts map[string]string `json:"output_artifacts,omitempty"`
}

// TaskSnapshot represents the observable state of a task inside a workflow run.
type TaskSnapshot struct {
	TaskID       string          `json:"task_id"`
	Entrypoint   string          `json:"entrypoint,omitempty"`
	Params       json.RawMessage `json:"params,omitempty"`
	Status       string          `json:"status"`
	Attempts     int             `json:"attempts"`
	ErrorMessage string          `json:"error_message,omitempty"`
}

// WorkflowSnapshot represents the observable state of a workflow run.
type WorkflowSnapshot struct {
	WorkflowID   string         `json:"workflow_id"`
	Name         string         `json:"name"`
	Version      string         `json:"version"`
	PartitionKey string         `json:"partition_key,omitempty"`
	Status       string         `json:"status"`
	CreatedAt    time.Time      `json:"created_at"`
	FinishedAt   *time.Time     `json:"finished_at,omitempty"`
	Tasks        []TaskSnapshot `json:"tasks"`
}
