---
name: go-graph-dsa
description: >-
  Engineering workflow and zero-allocation standards for the Go Control Plane
  graph and scheduler packages (engine/internal/graph, engine/internal/scheduler).
  Use when implementing, modifying, or benchmarking Go graph algorithms,
  topological sorting, cycle detection, critical path analysis, or ready heaps.
---

# Go Graph Core & Pure DSA Skill

Use this skill whenever working on `engine/internal/graph` or `engine/internal/scheduler`.

## Core Constraints

1. **Zero Unnecessary Heap Allocations**:
   - Pre-allocate slices and maps with exact capacities (`make([]NodeID, 0, n)`).
   - Avoid `interface{}`, `any`, and `reflect` in hot scheduling loops.
   - Use dense integer `NodeID` indices (`uint32` or `int`) rather than string map lookups during topological traversal and indegree updates.
2. **Standard Library Only**:
   - Keep `engine/internal/graph` strictly on the Go 1.23+ standard library (`container/heap`, `sync`).
   - Do not add external graph libraries.
3. **Concurrency & Lock Boundaries**:
   - Graph topology is immutable after validation (`Kahn` + `3-color DFS`). Reads require zero locks.
   - Guard mutable `ExecutionContext` state (`remainingIndegrees`, `readyHeap`, `activeLeases`) with a dedicated `sync.Mutex` or granular `sync.RWMutex`.
   - Never perform network I/O or database calls while holding the scheduler lock.
4. **Error Wrapping**:
   - Always wrap errors with context: `fmt.Errorf("graph validate: %w", err)`.

## Mandatory Verification Gates

Run all three checks before committing changes to `engine/`:

```bash
# 1. Race detector and unit tests
go test -race -v ./engine/...

# 2. Strict linter check (.golangci.yml)
golangci-lint run ./engine/...

# 3. Micro-benchmark (100K nodes must stay < 250ms, dispatch < 10ms)
go test -benchmem -bench=. ./engine/internal/graph/...
```
