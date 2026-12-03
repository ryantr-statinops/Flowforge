package graph

import (
	"errors"
	"fmt"
	"strings"
)

// ErrCycleDetected is returned when a cycle is found in the workflow graph.
var ErrCycleDetected = errors.New("cycle detected")

const (
	colorWhite uint8 = 0
	colorGray  uint8 = 1
	colorBlack uint8 = 2
)

type dfsFrame struct {
	node    NodeID
	edgeIdx int
}

// DetectCycle performs an iterative 3-color DFS over the DAG.
// If a cycle exists, it returns the cycle path (node keys) and an error wrapping ErrCycleDetected.
// Iterative traversal avoids goroutine stack growth on deep 100K-node chains.
func (d *DAG) DetectCycle() ([]string, error) {
	n := len(d.NodeKeys)
	if n == 0 {
		return nil, nil
	}

	colors := make([]uint8, n)
	parent := make([]int32, n)
	for i := range parent {
		parent[i] = -1
	}

	stackCap := 256
	if n < stackCap {
		stackCap = n
	}
	stack := make([]dfsFrame, 0, stackCap)

	for start := 0; start < n; start++ {
		if colors[start] != colorWhite {
			continue
		}

		colors[start] = colorGray
		stack = append(stack, dfsFrame{node: NodeID(start), edgeIdx: 0})

		for len(stack) > 0 {
			top := &stack[len(stack)-1]
			neighbors := d.OutEdges[top.node]

			if top.edgeIdx >= len(neighbors) {
				colors[top.node] = colorBlack
				stack = stack[:len(stack)-1]
				continue
			}

			next := neighbors[top.edgeIdx]
			top.edgeIdx++

			switch colors[next] {
			case colorGray:
				cyclePath := d.reconstructCycle(top.node, next, parent)
				return cyclePath, fmt.Errorf("graph validate (%s): %w", strings.Join(cyclePath, " -> "), ErrCycleDetected)
			case colorWhite:
				colors[next] = colorGray
				parent[next] = int32(top.node)
				stack = append(stack, dfsFrame{node: next, edgeIdx: 0})
			}
		}
	}

	return nil, nil
}

func (d *DAG) reconstructCycle(from, target NodeID, parent []int32) []string {
	// Walk backward from 'from' to 'target' via parent pointers, then reverse.
	rev := make([]string, 0, 8)
	rev = append(rev, d.NodeKeys[target])
	curr := from
	for curr != target {
		rev = append(rev, d.NodeKeys[curr])
		p := parent[curr]
		if p < 0 {
			break
		}
		curr = NodeID(p)
	}
	rev = append(rev, d.NodeKeys[target])

	// Reverse in place to produce forward cycle order: target -> ... -> from -> target.
	for l, r := 0, len(rev)-1; l < r; l, r = l+1, r-1 {
		rev[l], rev[r] = rev[r], rev[l]
	}
	return rev
}
