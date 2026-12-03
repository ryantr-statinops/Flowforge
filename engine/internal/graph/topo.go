package graph

import "fmt"

// TopologicalSort computes a deterministic Kahn topological ordering of the DAG.
// It uses the output slice itself as a FIFO queue to avoid extra heap allocations.
func (d *DAG) TopologicalSort() ([]NodeID, error) {
	n := len(d.NodeKeys)
	if n == 0 {
		return nil, nil
	}

	remaining := make([]uint32, n)
	copy(remaining, d.InDegrees)

	order := make([]NodeID, 0, n)
	for i := 0; i < n; i++ {
		if remaining[i] == 0 {
			order = append(order, NodeID(i))
		}
	}

	for head := 0; head < len(order); head++ {
		curr := order[head]
		for _, next := range d.OutEdges[curr] {
			remaining[next]--
			if remaining[next] == 0 {
				order = append(order, next)
			}
		}
	}

	if len(order) != n {
		return nil, fmt.Errorf("topological sort processed %d of %d nodes: %w", len(order), n, ErrCycleDetected)
	}

	return order, nil
}

// Validate verifies acyclicity with detailed cycle path reporting and returns a topological order.
func (d *DAG) Validate() ([]NodeID, error) {
	if _, err := d.DetectCycle(); err != nil {
		return nil, err
	}
	return d.TopologicalSort()
}
