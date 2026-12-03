package graph

import (
	"strconv"
	"testing"
)

func buildLayeredDAGSpecs(n int, width int) []NodeSpec {
	specs := make([]NodeSpec, n)
	for i := 0; i < n; i++ {
		id := "n_" + strconv.Itoa(i)
		var deps []string
		if i >= width {
			// Connect each node to 2 predecessors in the previous layer.
			p1 := i - width
			deps = append(deps, "n_"+strconv.Itoa(p1))
			if i%width != 0 {
				deps = append(deps, "n_"+strconv.Itoa(p1-1))
			}
		}
		specs[i] = NodeSpec{
			ID:                  id,
			Dependencies:        deps,
			EstimatedDurationMs: int64((i % 50) + 1),
			Priority:            int32(i % 10),
		}
	}
	return specs
}

func BenchmarkValidateAndCriticalPath100K(b *testing.B) {
	specs := buildLayeredDAGSpecs(100_000, 100)
	dag, err := BuildDAG(specs)
	if err != nil {
		b.Fatalf("build 100k dag error: %v", err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		order, err := dag.Validate()
		if err != nil {
			b.Fatalf("validate error: %v", err)
		}
		_ = dag.ComputeCriticalPath(order)
	}
}

func BenchmarkReadyHeapPushPop100K(b *testing.B) {
	const count = 100_000
	heap := NewReadyHeap(count)

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for j := 0; j < count; j++ {
			heap.Push(ReadyItem{
				ID:           NodeID(j),
				CriticalRank: int64(j % 1000),
				Priority:     int32(j % 10),
			})
		}
		for j := 0; j < count; j++ {
			_, _ = heap.Pop()
		}
	}
}

func BenchmarkExecutionStateDispatch10K(b *testing.B) {
	specs := buildLayeredDAGSpecs(10_000, 100)
	dag, err := BuildDAG(specs)
	if err != nil {
		b.Fatalf("build 10k dag error: %v", err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		state, err := NewExecutionState(dag)
		if err != nil {
			b.Fatalf("new state error: %v", err)
		}
		for !state.IsDone() {
			id, ok := state.PopReady()
			if !ok {
				break
			}
			if _, err := state.MarkCompleted(id, false); err != nil {
				b.Fatalf("mark completed error: %v", err)
			}
		}
	}
}
