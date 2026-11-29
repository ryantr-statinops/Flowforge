# Phase 01: Graph Core & Pure DSA

## 1. Objectives & Scope

The objective of **Phase 01** is to build a high-performance, standalone, zero-dependency Directed Acyclic Graph (DAG) computation package in Go. 

This package serves as the core foundation for the entire Flowforge execution engine. All algorithms (Topological Sort, Cycle Detection, Dynamic Critical Path, and Priority Heaps) are implemented from first principles without third-party graph dependencies.

---

## 2. File Tree & Package Deliverables

All source code for this phase resides within the `internal/graph` package:

```text
engine/
└── internal/
    └── graph/
        ├── graph.go             # Node, Edge, and Graph structures with dual-adjacency lists
        ├── topo.go              # Kahn's Algorithm for linear topological sorting
        ├── cycle.go             # 3-Color DFS cycle detection and diagnostic path tracer
        ├── critical_path.go     # Dynamic programming Critical Path calculator
        ├── priority_queue.go    # Max-Heap priority queue for ready task ordering
        ├── graph_test.go        # Unit tests covering all topological permutations
        └── benchmark_test.go    # Synthetic benchmarks for 1K, 10K, and 100K node graphs
```

---

## 3. Granular Task Checklist

- [ ] **Task 1.1: Graph Foundation & Adjacency Lists (`graph.go`)**
  - [ ] Implement `NodeID` type and `TaskNode` struct.
  - [ ] Implement `Graph` struct with `Nodes map[NodeID]*TaskNode`.
  - [ ] Implement `AddNode(id NodeID, estimatedMs int64, priority int)` method.
  - [ ] Implement `AddEdge(from, to NodeID)` method, updating both `Dependencies` and `Dependents` slices and incrementing indegree.
  - [ ] Implement node and edge lookup helpers.

- [ ] **Task 1.2: Kahn's Topological Sorting (`topo.go`)**
  - [ ] Implement `TopologicalSort() ([]NodeID, error)`.
  - [ ] Compute linear ordering in $O(V + E)$ time.
  - [ ] Return `ErrCycleDetected` if ordering length does not equal total nodes.

- [ ] **Task 1.3: 3-Color DFS Cycle Detection & Diagnostics (`cycle.go`)**
  - [ ] Implement `FindCycleTrace() ([]NodeID, bool)` using White/Gray/Black coloring.
  - [ ] Reconstruct and return the exact circular path trace when a back-edge is encountered.

- [ ] **Task 1.4: Dynamic Critical Path Calculator (`critical_path.go`)**
  - [ ] Implement `ComputeCriticalPathRanks(topoOrder []NodeID)` using dynamic programming over reverse topological order.
  - [ ] Assign `CriticalRank` to each node representing the longest path duration to any sink.

- [ ] **Task 1.5: Priority Max-Heap (`priority_queue.go`)**
  - [ ] Implement standard `container/heap` interface for `TaskPriorityQueue`.
  - [ ] Order by compound score: $(\text{Priority} \times 1,000,000) + \text{CriticalRank}$.

- [ ] **Task 1.6: Unit Tests & Verification (`graph_test.go`)**
  - [ ] Test linear sequential pipelines ($A \to B \to C$).
  - [ ] Test diamond graphs ($A \to [B, C] \to D$).
  - [ ] Test wide fan-out / fan-in graphs (1 source $\to 100$ parallel tasks $\to 1$ sink).
  - [ ] Test disconnected subgraphs.
  - [ ] Test cycle detection on direct self-loops ($A \to A$), 2-node cycles ($A \to B \to A$), and multi-node cycles ($A \to B \to C \to A$).

- [ ] **Task 1.7: Micro-Benchmarks (`benchmark_test.go`)**
  - [ ] Benchmark topological sorting with 1,000 nodes.
  - [ ] Benchmark topological sorting with 10,000 nodes.
  - [ ] Benchmark topological sorting with 100,000 nodes.
  - [ ] Benchmark memory allocations on hot-path operations.

---

## 4. Test Matrix & Edge Cases

| Test Case Name | Graph Topology | Expected Behavior |
|---|---|---|
| `TestLinearPipeline` | $A \to B \to C$ | Order $[A, B, C]$, Critical Rank: $A > B > C$ |
| `TestDiamondGraph` | $A \to B, C \to D$ | Order $[A, B/C, D]$, no cycle detected |
| `TestWideFanOutFanIn` | $S \to (N=100) \to E$ | All 100 intermediate nodes have indegree 1 |
| `TestDirectSelfLoop` | $A \to A$ | Rejection: cycle trace $[A \to A]$ |
| `TestIndirectCycle` | $A \to B \to C \to A$ | Rejection: cycle trace $[A \to B \to C \to A]$ |
| `TestDisconnectedComponents` | $[A \to B]$ and $[C \to D]$ | Valid sort containing all 4 nodes |

---

## 5. Performance Targets

| Metric | Target Threshold | Validation Command |
|---|---|---|
| **10,000 Nodes Topo Sort** | $< 25\text{ms}$ | `go test -bench=BenchmarkTopo10K` |
| **100,000 Nodes Topo Sort** | $< 250\text{ms}$ | `go test -bench=BenchmarkTopo100K` |
| **Cycle Trace Lookup** | $< 50\text{ms}$ for 10K nodes | `go test -bench=BenchmarkCycleDetection` |
| **Heap Push/Pop Overhead** | $< 100\text{ns}$ per op | `go test -bench=BenchmarkPriorityHeap` |

---

## 6. Definition of Done (DoD)

1. All tasks in Section 3 are implemented and checked off.
2. `go test -v -race ./internal/graph/...` passes with zero failures and zero race conditions.
3. Code coverage across `internal/graph` exceeds **95%**.
4. 100K node topological sort benchmark finishes in under 250 milliseconds.
5. Code passes `golangci-lint run --strict` with zero warnings.
