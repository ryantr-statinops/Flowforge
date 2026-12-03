package graph

import (
	"errors"
	"fmt"
)

// NodeID is a dense integer index identifying a node in a compiled DAG.
// Using dense uint32 indices avoids string map lookups in hot scheduling loops.
type NodeID uint32

var (
	// ErrEmptyNodeID is returned when a NodeSpec has an empty ID.
	ErrEmptyNodeID = errors.New("empty node id")
	// ErrDuplicateNode is returned when two NodeSpecs share the same ID.
	ErrDuplicateNode = errors.New("duplicate node id")
	// ErrMissingDependency is returned when a dependency references an unknown node ID.
	ErrMissingDependency = errors.New("missing dependency")
)

// NodeSpec describes an input task node before DAG compilation.
type NodeSpec struct {
	ID                  string
	Dependencies        []string
	EstimatedDurationMs int64
	Priority            int32
}

// DAG is an immutable, compact adjacency-list representation of a workflow graph.
// After BuildDAG succeeds, topology slices are read-only and safe for lock-free reads.
type DAG struct {
	KeyToID    map[string]NodeID
	NodeKeys   []string
	OutEdges   [][]NodeID
	InEdges    [][]NodeID
	InDegrees  []uint32
	Weights    []int64
	Priorities []int32
}

// BuildDAG compiles a slice of NodeSpec into a compact, zero-indirection DAG.
// It validates node uniqueness and dependency existence, but does not run cycle detection.
func BuildDAG(specs []NodeSpec) (*DAG, error) {
	n := len(specs)
	dag := &DAG{
		KeyToID:    make(map[string]NodeID, n),
		NodeKeys:   make([]string, n),
		OutEdges:   make([][]NodeID, n),
		InEdges:    make([][]NodeID, n),
		InDegrees:  make([]uint32, n),
		Weights:    make([]int64, n),
		Priorities: make([]int32, n),
	}

	for i, spec := range specs {
		if spec.ID == "" {
			return nil, fmt.Errorf("graph build at index %d: %w", i, ErrEmptyNodeID)
		}
		if _, exists := dag.KeyToID[spec.ID]; exists {
			return nil, fmt.Errorf("graph build node %q: %w", spec.ID, ErrDuplicateNode)
		}
		id := NodeID(i)
		dag.KeyToID[spec.ID] = id
		dag.NodeKeys[i] = spec.ID
		dag.Priorities[i] = spec.Priority
		if spec.EstimatedDurationMs > 0 {
			dag.Weights[i] = spec.EstimatedDurationMs
		} else {
			dag.Weights[i] = 1
		}
	}

	// Pre-size InEdges from declared dependencies; OutEdges grow dynamically as parents are linked.
	for i, spec := range specs {
		childID := NodeID(i)
		if len(spec.Dependencies) == 0 {
			continue
		}
		inList := make([]NodeID, 0, len(spec.Dependencies))
		for _, depKey := range spec.Dependencies {
			parentID, ok := dag.KeyToID[depKey]
			if !ok {
				return nil, fmt.Errorf("graph build node %q depends on %q: %w", spec.ID, depKey, ErrMissingDependency)
			}
			inList = append(inList, parentID)
			dag.OutEdges[parentID] = append(dag.OutEdges[parentID], childID)
		}
		dag.InEdges[childID] = inList
		dag.InDegrees[childID] = uint32(len(inList))
	}

	return dag, nil
}

// Count returns the total number of nodes in the DAG.
func (d *DAG) Count() int {
	return len(d.NodeKeys)
}

// Lookup resolves an external node key to its dense NodeID.
func (d *DAG) Lookup(key string) (NodeID, bool) {
	id, ok := d.KeyToID[key]
	return id, ok
}

// Key returns the external string key for a dense NodeID.
func (d *DAG) Key(id NodeID) string {
	return d.NodeKeys[id]
}

// Neighbors returns the direct downstream dependents of id.
func (d *DAG) Neighbors(id NodeID) []NodeID {
	return d.OutEdges[id]
}

// Parents returns the direct upstream dependencies of id.
func (d *DAG) Parents(id NodeID) []NodeID {
	return d.InEdges[id]
}
