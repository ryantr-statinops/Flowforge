package graph

import (
	"errors"
	"sync"
	"testing"
)

func TestBuildDAGValidationErrors(t *testing.T) {
	t.Run("empty node id", func(t *testing.T) {
		_, err := BuildDAG([]NodeSpec{{ID: ""}})
		if !errors.Is(err, ErrEmptyNodeID) {
			t.Fatalf("expected ErrEmptyNodeID, got %v", err)
		}
	})

	t.Run("duplicate node id", func(t *testing.T) {
		_, err := BuildDAG([]NodeSpec{{ID: "a"}, {ID: "a"}})
		if !errors.Is(err, ErrDuplicateNode) {
			t.Fatalf("expected ErrDuplicateNode, got %v", err)
		}
	})

	t.Run("missing dependency", func(t *testing.T) {
		_, err := BuildDAG([]NodeSpec{{ID: "a", Dependencies: []string{"nonexistent"}}})
		if !errors.Is(err, ErrMissingDependency) {
			t.Fatalf("expected ErrMissingDependency, got %v", err)
		}
	})
}

func TestCycleDetectionAndTopologicalSort(t *testing.T) {
	t.Run("self loop", func(t *testing.T) {
		dag, err := BuildDAG([]NodeSpec{{ID: "a", Dependencies: []string{"a"}}})
		if err != nil {
			t.Fatalf("unexpected build error: %v", err)
		}
		path, err := dag.DetectCycle()
		if !errors.Is(err, ErrCycleDetected) {
			t.Fatalf("expected ErrCycleDetected, got %v", err)
		}
		if len(path) < 2 || path[0] != "a" || path[len(path)-1] != "a" {
			t.Fatalf("unexpected cycle path: %v", path)
		}
	})

	t.Run("three node cycle", func(t *testing.T) {
		dag, err := BuildDAG([]NodeSpec{
			{ID: "a", Dependencies: []string{"c"}},
			{ID: "b", Dependencies: []string{"a"}},
			{ID: "c", Dependencies: []string{"b"}},
		})
		if err != nil {
			t.Fatalf("unexpected build error: %v", err)
		}
		if _, err := dag.Validate(); !errors.Is(err, ErrCycleDetected) {
			t.Fatalf("expected ErrCycleDetected from Validate, got %v", err)
		}
		if _, err := dag.TopologicalSort(); !errors.Is(err, ErrCycleDetected) {
			t.Fatalf("expected ErrCycleDetected from TopologicalSort, got %v", err)
		}
	})

	t.Run("disconnected diamond DAG", func(t *testing.T) {
		dag, err := BuildDAG([]NodeSpec{
			{ID: "ingest_btc"},
			{ID: "ingest_eth"},
			{ID: "feat_btc", Dependencies: []string{"ingest_btc"}},
			{ID: "feat_eth", Dependencies: []string{"ingest_eth"}},
			{ID: "merge_signal", Dependencies: []string{"feat_btc", "feat_eth"}},
			{ID: "isolated_health"},
		})
		if err != nil {
			t.Fatalf("unexpected build error: %v", err)
		}
		order, err := dag.Validate()
		if err != nil {
			t.Fatalf("unexpected validate error: %v", err)
		}
		if len(order) != dag.Count() {
			t.Fatalf("expected %d nodes in topo order, got %d", dag.Count(), len(order))
		}

		pos := make(map[NodeID]int, len(order))
		for idx, id := range order {
			pos[id] = idx
		}
		for i := 0; i < dag.Count(); i++ {
			u := NodeID(i)
			for _, v := range dag.Neighbors(u) {
				if pos[u] >= pos[v] {
					t.Fatalf("topo invariant violated: %s (%d) >= %s (%d)", dag.Key(u), pos[u], dag.Key(v), pos[v])
				}
			}
		}
	})
}

func TestCriticalPathAndReadyHeap(t *testing.T) {
	// Branch A: root_a (10) -> mid_a (50) -> sink (10) => rank(root_a) = 70
	// Branch B: root_b (20) -> sink (10)              => rank(root_b) = 30
	dag, err := BuildDAG([]NodeSpec{
		{ID: "root_b", EstimatedDurationMs: 20},
		{ID: "root_a", EstimatedDurationMs: 10},
		{ID: "mid_a", Dependencies: []string{"root_a"}, EstimatedDurationMs: 50},
		{ID: "sink", Dependencies: []string{"mid_a", "root_b"}, EstimatedDurationMs: 10},
	})
	if err != nil {
		t.Fatalf("unexpected build error: %v", err)
	}

	state, err := NewExecutionState(dag)
	if err != nil {
		t.Fatalf("unexpected state error: %v", err)
	}

	first, ok := state.PopReady()
	if !ok || dag.Key(first) != "root_a" {
		t.Fatalf("expected critical path root_a first, got %q (ok=%v)", dag.Key(first), ok)
	}
	second, ok := state.PopReady()
	if !ok || dag.Key(second) != "root_b" {
		t.Fatalf("expected root_b second, got %q (ok=%v)", dag.Key(second), ok)
	}
}

func TestExecutionStateCompletionAndFailureCascade(t *testing.T) {
	t.Run("diamond completion with cached node", func(t *testing.T) {
		dag, err := BuildDAG([]NodeSpec{
			{ID: "a"},
			{ID: "b", Dependencies: []string{"a"}},
			{ID: "c", Dependencies: []string{"a"}},
			{ID: "d", Dependencies: []string{"b", "c"}},
		})
		if err != nil {
			t.Fatalf("build error: %v", err)
		}

		state, err := NewExecutionState(dag)
		if err != nil {
			t.Fatalf("state error: %v", err)
		}

		aID, ok := state.PopReady()
		if !ok || dag.Key(aID) != "a" {
			t.Fatalf("expected a, got %v", dag.Key(aID))
		}
		ready, err := state.MarkCompleted(aID, true)
		if err != nil || len(ready) != 2 {
			t.Fatalf("expected 2 ready nodes after a, got %v (err=%v)", ready, err)
		}

		for i := 0; i < 2; i++ {
			id, popped := state.PopReady()
			if !popped {
				t.Fatalf("expected ready node at step %d", i)
			}
			_, err := state.MarkCompleted(id, false)
			if err != nil {
				t.Fatalf("mark completed error: %v", err)
			}
		}

		dID, ok := state.PopReady()
		if !ok || dag.Key(dID) != "d" {
			t.Fatalf("expected d, got %q", dag.Key(dID))
		}
		if _, err := state.MarkCompleted(dID, false); err != nil {
			t.Fatalf("mark completed d error: %v", err)
		}
		if !state.IsDone() {
			t.Fatalf("expected execution state to be done")
		}
		stats := state.Stats()
		if stats.Cached != 1 || stats.Completed != 3 {
			t.Fatalf("unexpected stats: %+v", stats)
		}
	})

	t.Run("failure cascades only to downstream", func(t *testing.T) {
		dag, err := BuildDAG([]NodeSpec{
			{ID: "bad_root"},
			{ID: "child1", Dependencies: []string{"bad_root"}},
			{ID: "child2", Dependencies: []string{"child1"}},
			{ID: "independent"},
		})
		if err != nil {
			t.Fatalf("build error: %v", err)
		}

		state, err := NewExecutionState(dag)
		if err != nil {
			t.Fatalf("state error: %v", err)
		}

		badID, _ := dag.Lookup("bad_root")
		// Pop until we get bad_root (or pop both roots)
		for {
			id, ok := state.PopReady()
			if !ok {
				break
			}
			if id == badID {
				cancelled, err := state.MarkFailed(id)
				if err != nil {
					t.Fatalf("mark failed error: %v", err)
				}
				if len(cancelled) != 2 {
					t.Fatalf("expected 2 cancelled nodes, got %d", len(cancelled))
				}
			} else {
				if _, err := state.MarkCompleted(id, false); err != nil {
					t.Fatalf("mark completed independent error: %v", err)
				}
			}
		}

		if !state.IsDone() || !state.HasFailures() {
			t.Fatalf("expected done=true and hasFailures=true")
		}
		stats := state.Stats()
		if stats.Failed != 1 || stats.Cancelled != 2 || stats.Completed != 1 {
			t.Fatalf("unexpected failure cascade stats: %+v", stats)
		}
	})
}

func TestExecutionStateConcurrentWorkers(t *testing.T) {
	const fanOut = 64
	specs := make([]NodeSpec, 0, fanOut+2)
	specs = append(specs, NodeSpec{ID: "start"})
	midDeps := make([]string, 0, fanOut)
	for i := 0; i < fanOut; i++ {
		id := string(rune('a'+i/26)) + "_" + string(rune('0'+i%10)) + "_" + string(rune('A'+i%26))
		specs = append(specs, NodeSpec{ID: id, Dependencies: []string{"start"}})
		midDeps = append(midDeps, id)
	}
	specs = append(specs, NodeSpec{ID: "join", Dependencies: midDeps})

	dag, err := BuildDAG(specs)
	if err != nil {
		t.Fatalf("build error: %v", err)
	}
	state, err := NewExecutionState(dag)
	if err != nil {
		t.Fatalf("state error: %v", err)
	}

	var wg sync.WaitGroup
	const workers = 8
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !state.IsDone() {
				id, ok := state.PopReady()
				if !ok {
					continue
				}
				if _, err := state.MarkCompleted(id, false); err != nil {
					t.Errorf("concurrent mark completed error: %v", err)
				}
			}
		}()
	}
	wg.Wait()

	if !state.IsDone() {
		t.Fatalf("expected DAG to complete under concurrent workers")
	}
	if stats := state.Stats(); stats.Completed != fanOut+2 {
		t.Fatalf("expected %d completed, got %+v", fanOut+2, stats)
	}
}

func TestGraphAndHeapEdgeCases(t *testing.T) {
	// Empty DAG
	emptyDAG, err := BuildDAG(nil)
	if err != nil {
		t.Fatalf("empty build error: %v", err)
	}
	if _, err := emptyDAG.TopologicalSort(); err != nil {
		t.Fatalf("empty topo sort error: %v", err)
	}
	if ranks := emptyDAG.ComputeCriticalPath(nil); len(ranks) != 0 {
		t.Fatalf("expected empty ranks, got %d", len(ranks))
	}

	// ReadyHeap edge cases
	h := NewReadyHeap(-1)
	if h.Len() != 0 {
		t.Fatalf("expected Len 0")
	}
	if _, ok := h.Peek(); ok {
		t.Fatalf("expected Peek false on empty heap")
	}
	if _, ok := h.Pop(); ok {
		t.Fatalf("expected Pop false on empty heap")
	}
	// Equal priority & rank tie-break on lower NodeID
	h.Push(ReadyItem{ID: 5, Priority: 1, CriticalRank: 100})
	h.Push(ReadyItem{ID: 2, Priority: 1, CriticalRank: 100})
	h.Push(ReadyItem{ID: 3, Priority: 1, CriticalRank: 200})
	if top, ok := h.Peek(); !ok || top.ID != 3 || h.Len() != 3 {
		t.Fatalf("unexpected heap Peek: %+v ok=%v len=%d", top, ok, h.Len())
	}
	if p1, _ := h.Pop(); p1.ID != 3 {
		t.Fatalf("expected ID 3 first, got %d", p1.ID)
	}
	if p2, _ := h.Pop(); p2.ID != 2 {
		t.Fatalf("expected ID 2 on tie-break, got %d", p2.ID)
	}

	// Parents, NodeStatus, ReadyLen, and invalid state transitions
	dag, err := BuildDAG([]NodeSpec{
		{ID: "root", Priority: 1},
		{ID: "leaf", Dependencies: []string{"root"}},
	})
	if err != nil {
		t.Fatalf("build error: %v", err)
	}
	rootID, _ := dag.Lookup("root")
	leafID, _ := dag.Lookup("leaf")
	if parents := dag.Parents(leafID); len(parents) != 1 || parents[0] != rootID {
		t.Fatalf("unexpected parents for leaf: %v", parents)
	}

	state, err := NewExecutionState(dag)
	if err != nil {
		t.Fatalf("state error: %v", err)
	}
	if state.ReadyLen() != 1 {
		t.Fatalf("expected ReadyLen 1, got %d", state.ReadyLen())
	}
	if st, err := state.NodeStatus(leafID); err != nil || st != StatePending {
		t.Fatalf("expected StatePending, got %v err=%v", st, err)
	}
	if _, err := state.NodeStatus(NodeID(999)); err == nil {
		t.Fatalf("expected error for out-of-range NodeStatus")
	}
	if _, err := state.MarkCompleted(NodeID(999), false); err == nil {
		t.Fatalf("expected error for out-of-range MarkCompleted")
	}
	if _, err := state.MarkFailed(NodeID(999)); err == nil {
		t.Fatalf("expected error for out-of-range MarkFailed")
	}

	id, ok := state.PopReady()
	if !ok || id != rootID {
		t.Fatalf("expected rootID popped")
	}
	if _, ok := state.PopReady(); ok {
		t.Fatalf("expected no ready node after popping root")
	}
	if _, err := state.MarkCompleted(rootID, false); err != nil {
		t.Fatalf("mark completed error: %v", err)
	}
	if _, err := state.MarkCompleted(rootID, false); err == nil {
		t.Fatalf("expected duplicate MarkCompleted error")
	}
	if _, err := state.MarkFailed(rootID); err == nil {
		t.Fatalf("expected MarkFailed on completed node error")
	}
}

func TestExecutionStateCancelAll(t *testing.T) {
	dag, err := BuildDAG([]NodeSpec{
		{ID: "root"},
		{ID: "child", Dependencies: []string{"root"}},
		{ID: "done"},
	})
	if err != nil {
		t.Fatalf("build error: %v", err)
	}
	state, err := NewExecutionState(dag)
	if err != nil {
		t.Fatalf("state error: %v", err)
	}

	doneID, _ := dag.Lookup("done")
	for {
		id, ok := state.PopReady()
		if !ok {
			break
		}
		if id == doneID {
			if _, err := state.MarkCompleted(id, false); err != nil {
				t.Fatalf("mark completed error: %v", err)
			}
			break
		}
	}

	cancelled := state.CancelAll()
	if len(cancelled) != 2 {
		t.Fatalf("expected 2 cancelled nodes, got %d (%v)", len(cancelled), cancelled)
	}
	if !state.IsDone() {
		t.Fatal("expected execution state to be done after CancelAll")
	}
	stats := state.Stats()
	if stats.Cancelled != 2 || stats.Completed != 1 || stats.Failed != 0 {
		t.Fatalf("unexpected stats after CancelAll: %+v", stats)
	}
	if again := state.CancelAll(); len(again) != 0 {
		t.Fatalf("expected second CancelAll to be a no-op, got %v", again)
	}
}
