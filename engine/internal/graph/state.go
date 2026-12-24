package graph

import (
	"errors"
	"fmt"
	"sync"
)

// NodeState represents the lifecycle state of a node inside an ExecutionState.
type NodeState uint8

const (
	StatePending NodeState = iota
	StateReady
	StateRunning
	StateCompleted
	StateCached
	StateFailed
	StateCancelled
)

var (
	// ErrInvalidNodeID is returned when an operation references an out-of-range NodeID.
	ErrInvalidNodeID = errors.New("invalid node id")
	// ErrInvalidTransition is returned when a node state transition is invalid.
	ErrInvalidTransition = errors.New("invalid state transition")
)

// ExecutionStats summarizes the current execution progress of a DAG.
type ExecutionStats struct {
	Total     int
	Pending   int
	Ready     int
	Running   int
	Completed int
	Cached    int
	Failed    int
	Cancelled int
}

// ExecutionState tracks mutable in-degrees, node states, and the critical-path ReadyHeap
// for a single workflow execution. Topology (DAG and Ranks) is immutable after construction.
type ExecutionState struct {
	dag                *DAG
	ranks              []int64
	ready              *ReadyHeap
	remainingIndegrees []uint32
	states             []NodeState
	mu                 sync.RWMutex
	terminalCount      int
	failedCount        int
}

// NewExecutionState validates the DAG, computes critical-path ranks, and initializes
// the ready heap with all zero-indegree root nodes.
func NewExecutionState(dag *DAG) (*ExecutionState, error) {
	if dag == nil {
		return nil, fmt.Errorf("new execution state: nil dag")
	}

	topoOrder, err := dag.Validate()
	if err != nil {
		return nil, fmt.Errorf("new execution state: %w", err)
	}

	n := dag.Count()
	ranks := dag.ComputeCriticalPath(topoOrder)
	remaining := make([]uint32, n)
	copy(remaining, dag.InDegrees)

	states := make([]NodeState, n)
	ready := NewReadyHeap(n)

	for i := 0; i < n; i++ {
		if remaining[i] == 0 {
			id := NodeID(i)
			states[i] = StateReady
			ready.Push(ReadyItem{
				ID:           id,
				CriticalRank: ranks[i],
				Priority:     dag.Priorities[i],
			})
		}
	}

	return &ExecutionState{
		dag:                dag,
		ranks:              ranks,
		ready:              ready,
		remainingIndegrees: remaining,
		states:             states,
	}, nil
}

// PopReady pops the highest-priority ready node and transitions it to StateRunning.
func (s *ExecutionState) PopReady() (NodeID, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	item, ok := s.ready.Pop()
	if !ok {
		return 0, false
	}
	// Guard against nodes cancelled while sitting in the heap.
	for s.states[item.ID] != StateReady {
		item, ok = s.ready.Pop()
		if !ok {
			return 0, false
		}
	}

	s.states[item.ID] = StateRunning
	return item.ID, true
}

// Requeue transitions a running node back to StateReady and pushes it onto the ReadyHeap.
func (s *ExecutionState) Requeue(id NodeID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if int(id) >= len(s.states) {
		return fmt.Errorf("requeue %d: %w", id, ErrInvalidNodeID)
	}
	if s.states[id] != StateRunning {
		return fmt.Errorf("requeue node %q from state %d: %w", s.dag.NodeKeys[id], s.states[id], ErrInvalidTransition)
	}
	s.states[id] = StateReady
	s.ready.Push(ReadyItem{
		ID:           id,
		Priority:     s.dag.Priorities[id],
		CriticalRank: s.ranks[id],
	})
	return nil
}

// MarkCompleted transitions id to StateCompleted (or StateCached), decrements downstream
// in-degrees in O(out-degree), and pushes newly ready dependents into the ReadyHeap.
func (s *ExecutionState) MarkCompleted(id NodeID, cached bool) ([]NodeID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if int(id) >= len(s.states) {
		return nil, fmt.Errorf("mark completed %d: %w", id, ErrInvalidNodeID)
	}

	curr := s.states[id]
	if curr != StateRunning && curr != StateReady {
		return nil, fmt.Errorf("mark completed node %q from state %d: %w", s.dag.NodeKeys[id], curr, ErrInvalidTransition)
	}

	if cached {
		s.states[id] = StateCached
	} else {
		s.states[id] = StateCompleted
	}
	s.terminalCount++

	neighbors := s.dag.OutEdges[id]
	var newlyReady []NodeID
	if len(neighbors) > 0 {
		newlyReady = make([]NodeID, 0, len(neighbors))
	}

	for _, child := range neighbors {
		if s.states[child] != StatePending {
			continue
		}
		if s.remainingIndegrees[child] > 0 {
			s.remainingIndegrees[child]--
		}
		if s.remainingIndegrees[child] == 0 {
			s.states[child] = StateReady
			s.ready.Push(ReadyItem{
				ID:           child,
				CriticalRank: s.ranks[child],
				Priority:     s.dag.Priorities[child],
			})
			newlyReady = append(newlyReady, child)
		}
	}

	return newlyReady, nil
}

// MarkFailed marks id as StateFailed and cascades StateCancelled to all reachable
// non-terminal downstream dependents, returning the list of cancelled nodes.
func (s *ExecutionState) MarkFailed(id NodeID) ([]NodeID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if int(id) >= len(s.states) {
		return nil, fmt.Errorf("mark failed %d: %w", id, ErrInvalidNodeID)
	}

	curr := s.states[id]
	if curr != StateRunning && curr != StateReady {
		return nil, fmt.Errorf("mark failed node %q from state %d: %w", s.dag.NodeKeys[id], curr, ErrInvalidTransition)
	}

	s.states[id] = StateFailed
	s.terminalCount++
	s.failedCount++

	// Iterative BFS to cancel all downstream dependents.
	queue := make([]NodeID, 0, len(s.dag.OutEdges[id]))
	queue = append(queue, s.dag.OutEdges[id]...)

	var cancelled []NodeID
	for head := 0; head < len(queue); head++ {
		node := queue[head]
		st := s.states[node]
		if st == StatePending || st == StateReady {
			s.states[node] = StateCancelled
			s.terminalCount++
			cancelled = append(cancelled, node)
			queue = append(queue, s.dag.OutEdges[node]...)
		}
	}

	return cancelled, nil
}

// CancelAll transitions every non-terminal node to StateCancelled and returns
// the cancelled node IDs. Ready heap entries for cancelled nodes are ignored
// lazily by PopReady.
func (s *ExecutionState) CancelAll() []NodeID {
	s.mu.Lock()
	defer s.mu.Unlock()

	cancelled := make([]NodeID, 0, len(s.states))
	for id, state := range s.states {
		switch state {
		case StatePending, StateReady, StateRunning:
			s.states[id] = StateCancelled
			s.terminalCount++
			cancelled = append(cancelled, NodeID(id))
		}
	}
	return cancelled
}

// NodeStatus returns the current lifecycle state of id.
func (s *ExecutionState) NodeStatus(id NodeID) (NodeState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if int(id) >= len(s.states) {
		return 0, fmt.Errorf("node status %d: %w", id, ErrInvalidNodeID)
	}
	return s.states[id], nil
}

// IsDone reports whether all nodes in the DAG have reached a terminal state.
func (s *ExecutionState) IsDone() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.terminalCount == len(s.states)
}

// HasFailures reports whether at least one node has failed.
func (s *ExecutionState) HasFailures() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.failedCount > 0
}

// ReadyLen returns the number of items currently queued in the ReadyHeap.
func (s *ExecutionState) ReadyLen() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ready.Len()
}

// Stats returns a point-in-time snapshot of node counts by state.
func (s *ExecutionState) Stats() ExecutionStats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	stats := ExecutionStats{Total: len(s.states)}
	for _, st := range s.states {
		switch st {
		case StatePending:
			stats.Pending++
		case StateReady:
			stats.Ready++
		case StateRunning:
			stats.Running++
		case StateCompleted:
			stats.Completed++
		case StateCached:
			stats.Cached++
		case StateFailed:
			stats.Failed++
		case StateCancelled:
			stats.Cancelled++
		}
	}
	return stats
}
