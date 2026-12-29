package api

import "sync"

const maxLogsPerWorkflow = 10000

// TaskLogChunk mirrors proto TaskLogChunk for streamed worker stdout/stderr.
type TaskLogChunk struct {
	WorkflowID      string `json:"workflow_id"`
	TaskID          string `json:"task_id"`
	LeaseID         string `json:"lease_id"`
	TraceID         string `json:"trace_id,omitempty"`
	Stream          string `json:"stream"`
	Line            string `json:"line"`
	TimestampUnixMs int64  `json:"timestamp_unix_ms"`
	Attempt         int32  `json:"attempt"`
}

// LogStreamAck mirrors proto LogStreamAck returned after client-streaming task logs.
type LogStreamAck struct {
	ReceivedChunks uint64 `json:"received_chunks"`
}

// LogStore maintains bounded in-memory task log chunks indexed by workflow_id.
type LogStore struct {
	logs map[string][]TaskLogChunk
	mu   sync.RWMutex
}

// NewLogStore constructs an empty LogStore.
func NewLogStore() *LogStore {
	return &LogStore{
		logs: make(map[string][]TaskLogChunk),
	}
}

// Append records a log chunk for its workflow, trimming oldest entries if bounded capacity is exceeded.
func (s *LogStore) Append(chunk *TaskLogChunk) {
	if chunk.WorkflowID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logs[chunk.WorkflowID] = append(s.logs[chunk.WorkflowID], *chunk)
	entries := s.logs[chunk.WorkflowID]
	if len(entries) > maxLogsPerWorkflow {
		s.logs[chunk.WorkflowID] = entries[len(entries)-maxLogsPerWorkflow:]
	}
}

// List returns a copy of recorded log chunks for the given workflow_id.
func (s *LogStore) List(workflowID string) []TaskLogChunk {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entries := s.logs[workflowID]
	if len(entries) == 0 {
		return []TaskLogChunk{}
	}
	out := make([]TaskLogChunk, len(entries))
	copy(out, entries)
	return out
}
