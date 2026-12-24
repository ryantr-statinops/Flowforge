# 03 - DSA Design & Core Algorithms

## 1. Algorithmic Philosophy

Flowforge rejects external graph libraries in its core engine. Every graph data structure, traversal algorithm, and priority scheduler is implemented from first principles in Go. 

By implementing custom graph primitives, Flowforge achieves:
* **Zero Allocations on Hot Paths:** Pre-allocated slices and struct pooling for task state transitions.
* **Exact Time and Space Guarantees:** Strict $O(V + E)$ complexity without generic abstraction overhead.
* **Event-Driven Mutability:** Instantaneous $O(1)$ indegree decrements when tasks finish, bypassing full graph traversals.

---

## 2. Core Graph Data Structures

Flowforge models DAGs using dual-adjacency lists to allow rapid lookup of both upstream dependencies (parents) and downstream dependents (children).

```go
package graph

type NodeID string

type TaskNode struct {
    ID           NodeID
    EstimatedMs  int64            // Estimated execution duration for Critical Path calculation
    Dependencies []NodeID         // In-edges: Upstream tasks that must complete first
    Dependents   []NodeID         // Out-edges: Downstream tasks waiting on this node
    Indegree     int              // Total count of unresolved dependencies
    Priority     int              // Base user priority (default: 0)
    CriticalRank int64            // Longest path weight to terminal sink
}

type Graph struct {
    Nodes map[NodeID]*TaskNode
}

func NewGraph() *Graph {
    return &Graph{
        Nodes: make(map[NodeID]*TaskNode),
    }
}
```

### Complexity Analysis
* **Space Complexity:** $O(V + E)$ where $V$ is total task nodes and $E$ is total dependency edges.
* **Node Insertion:** $O(1)$ average time.
* **Edge Insertion:** $O(1)$ amortized append to slice.
* **Downstream Neighbor Lookup:** $O(1)$ direct slice access.

---

## 3. Graph Validation & Topological Sorting

When a workflow is submitted, the engine validates that the graph is well-formed, non-empty, and free of cycles.

### 3.1 Kahn's Algorithm ($O(V + E)$)
Kahn’s algorithm computes a valid linear topological ordering while simultaneously confirming graph validity.

```go
func (g *Graph) TopologicalSort() ([]NodeID, error) {
    inDegree := make(map[NodeID]int, len(g.Nodes))
    var zeroQueue []NodeID

    for id, node := range g.Nodes {
        inDegree[id] = len(node.Dependencies)
        if inDegree[id] == 0 {
            zeroQueue = append(zeroQueue, id)
        }
    }

    var order []NodeID
    for len(zeroQueue) > 0 {
        curr := zeroQueue[0]
        zeroQueue = zeroQueue[1:]
        order = append(order, curr)

        for _, depID := range g.Nodes[curr].Dependents {
            inDegree[depID]--
            if inDegree[depID] == 0 {
                zeroQueue = append(zeroQueue, depID)
            }
        }
    }

    if len(order) != len(g.Nodes) {
        return nil, ErrCycleDetected
    }
    return order, nil
}
```

### 3.2 Cycle Detection & Diagnostics via 3-Color DFS ($O(V + E)$)
If Kahn's algorithm detects a cycle, Flowforge invokes a 3-Color Depth-First Search (DFS) to extract the **exact cycle path trace** for immediate developer feedback.

* **WHITE (0):** Unvisited node.
* **GRAY (1):** Currently in the active recursion call stack (ancestor).
* **BLACK (2):** Fully visited node and all its subtrees.

```go
type Color int
const (
    White Color = iota
    Gray
    Black
)

func (g *Graph) FindCycleTrace() ([]NodeID, bool) {
    colors := make(map[NodeID]Color, len(g.Nodes))
    parent := make(map[NodeID]NodeID, len(g.Nodes))
    var cycle []NodeID

    var dfs func(u NodeID) bool
    dfs = func(u NodeID) bool {
        colors[u] = Gray
        for _, v := range g.Nodes[u].Dependents {
            if colors[v] == Gray {
                // Back-edge detected! Reconstruct the cycle path
                cycle = append(cycle, v, u)
                curr := u
                for curr != v {
                    curr = parent[curr]
                    cycle = append(cycle, curr)
                }
                reverse(cycle)
                return true
            }
            if colors[v] == White {
                parent[v] = u
                if dfs(v) {
                    return true
                }
            }
        }
        colors[u] = Black
        return false
    }

    for id := range g.Nodes {
        if colors[id] == White {
            if dfs(id) {
                return cycle, true
            }
        }
    }
    return nil, false
}
```

---

## 4. Event-Driven Reactive Indegree Decrement ($O(1)$)

During execution, Flowforge **never** re-traverses the graph to determine which tasks are ready to run.

Instead, the Go coordinator maintains a runtime table of remaining unresolved dependencies (`remaining_indegree`):

```go
type ExecutionContext struct {
    mu                 sync.Mutex
    RemainingIndegrees map[NodeID]int
    ReadyHeap          *TaskPriorityQueue
}

func (ctx *ExecutionContext) OnTaskComplete(completedID NodeID, g *Graph) []NodeID {
    ctx.mu.Lock()
    defer ctx.mu.Unlock()

    var newlyReady []NodeID
    // Only traverse direct downstream dependents
    for _, dependentID := range g.Nodes[completedID].Dependents {
        ctx.RemainingIndegrees[dependentID]--
        if ctx.RemainingIndegrees[dependentID] == 0 {
            newlyReady = append(newlyReady, dependentID)
            heap.Push(ctx.ReadyHeap, g.Nodes[dependentID])
        }
    }
    return newlyReady
}
```
* **Performance:** Each task completion touches only its immediate children. Overall scheduling overhead across the entire workflow execution remains strictly $O(E)$.

---

## 5. Critical Path Analysis (Makespan Minimization)

In large-scale DAGs, assigning workers on a purely FIFO basis can lead to **critical path starvation**—where a task on a long sequential dependency chain waits in queue behind hundreds of non-critical parallel tasks.

Flowforge calculates the **Critical Path** (the longest weighted path from each node to any terminal sink) using Dynamic Programming over the reverse topological order:

$$\text{CriticalRank}(u) = \text{EstimatedMs}(u) + \max_{v \in \text{Dependents}(u)} \left( \text{CriticalRank}(v) \right)$$

```go
func (g *Graph) ComputeCriticalPathRanks(topoOrder []NodeID) {
    // Traverse in reverse topological order (from sinks to sources)
    for i := len(topoOrder) - 1; i >= 0; i-- {
        node := g.Nodes[topoOrder[i]]
        var maxChildRank int64 = 0
        for _, depID := range node.Dependents {
            child := g.Nodes[depID]
            if child.CriticalRank > maxChildRank {
                maxChildRank = child.CriticalRank
            }
        }
        node.CriticalRank = node.EstimatedMs + maxChildRank
    }
}
```

---

## 6. Priority Max-Heap for Ready Tasks

When tasks transition to `READY`, they enter a binary Max-Heap ordered by a compound scheduling priority score:

$$\text{Score}(u) = (\text{Priority}(u) \times 1,000,000) + \text{CriticalRank}(u)$$

```go
type TaskPriorityQueue []*TaskNode

func (pq TaskPriorityQueue) Len() int           { return len(pq) }
func (pq TaskPriorityQueue) Less(i, j int) bool {
    scoreI := (int64(pq[i].Priority) * 1000000) + pq[i].CriticalRank
    scoreJ := (int64(pq[j].Priority) * 1000000) + pq[j].CriticalRank
    return scoreI > scoreJ // Max-Heap: Highest score popped first
}
func (pq TaskPriorityQueue) Swap(i, j int)      { pq[i], pq[j] = pq[j], pq[i] }
func (pq *TaskPriorityQueue) Push(x any)        { *pq = append(*pq, x.(*TaskNode)) }
func (pq *TaskPriorityQueue) Pop() any {
    old := *pq
    n := len(old)
    item := old[n-1]
    *pq = old[0 : n-1]
    return item
}
```

* **Push Operation:** $O(\log K)$ where $K$ is the number of currently ready tasks.
* **Pop Next Task for Leased Worker:** $O(\log K)$.
* **Result:** Guaranteed optimal prioritization of bottleneck tasks, shortening the total workflow makespan.

---

## 7. Execution Policies

### 7.1 Retries

- `RetryPolicy.MaxAttempts` is the total number of executions allowed for a task, including the first attempt.
- An attempt is counted only after an assignment has been successfully pushed to a worker. Failed worker acquisition and failed assignment pushes do not consume attempts.
- When a task reports `FAILED` (including lease expiry) and attempts remain, the task is requeued after a bounded backoff: `BackoffInitialMs * BackoffMultiplier^(attempts-1)`, capped at 30 seconds.
- `PREEMPTED` does not consume the failure path: the task is requeued immediately.
- Quality-gate tasks are fail-fast. They always run with one attempt and are never retried automatically.
- Existing checkpoints with status `RUNNING` describe an attempt that is still in progress or waiting to retry; only `COMPLETED`, `CACHED`, and `FAILED` checkpoints are terminal during recovery.

### 7.2 Timeouts

- `TimeoutSeconds` defines a per-task deadline. The effective lease expiry is the earlier of the global lease TTL and the task deadline.
- Lease expiry is reported to the scheduler as a failed attempt. It then follows the retry policy above; after the final attempt the task is marked `FAILED` and downstream dependents are cancelled.
- The engine cannot forcibly terminate code already running inside a worker. Expiry releases the lease and makes late reports no-ops; worker-side cancellation is best-effort.

### 7.3 Concurrency Limits

- `WorkflowSubmission.ConcurrencyLimit` bounds the number of simultaneously active leases for one workflow.
- A value of `0` means unlimited. Cache hits do not consume a lease slot.
- A ready task that cannot dispatch because the workflow limit is reached returns to `READY` and is reconsidered on a later dispatch trigger.

### 7.4 Report Ownership and Idempotency

- A task report is applied through its lease. The lease is the source of truth for workflow, task, worker, and node identity.
- Reports whose task, workflow, or worker do not match the lease are rejected with `ErrLeaseMismatch`.
- Reports for unknown leases are rejected with `ErrLeaseNotFound`, unless the referenced task is already in a terminal state. Duplicate and late terminal reports are ignored without changing state or capacity.
