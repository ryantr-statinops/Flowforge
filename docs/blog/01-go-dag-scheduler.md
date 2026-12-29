# The Go In-Memory DAG Scheduler and Zero-Allocation Ready Heap

Most data orchestrators treat the scheduler as a stateless loop that polls a relational database every few seconds. Flowforge flips that model: the control plane keeps the active DAG in memory in Go and reacts to task completions as they arrive over persistent gRPC streams.

## Why Database Polling Hits a Wall

When a 50-task pipeline runs on a poll-driven scheduler with a 2-second loop, the minimum wall-clock overhead is over 100 seconds even if every task takes 1 millisecond. Moving the active graph state into memory removes database round-trips from the critical dispatch path.

## Graph Core (`engine/internal/graph`)

Before adding networking or persistence, Flowforge's graph engine was built around three requirements:

1. **Cycle Detection and Topological Ordering:** 3-color DFS catches cycles at submission time, and Kahn's algorithm orders nodes for execution. On 100,000 nodes, topological sort and critical-path analysis run in **4.39 ms/op** (`9 allocs/op`).
2. **Critical-Path-First Priority:** Instead of FIFO dispatch, each node is scored by its longest remaining path to a sink. Bottleneck chains get worker capacity first, reducing total pipeline makespan.
3. **Zero-Allocation Ready Heap:** The hot scheduling loop uses a pre-sized binary max-heap (`15.60 ms/op` across 100,000 push/pop operations with `0 B/op` and `0 allocs/op`), avoiding GC pressure under bursty DAG fan-out.

## Reactive Dispatch (`engine/internal/scheduler`)

When a worker reports task completion:

1. Dependent indegrees decrement in `O(1)`.
2. Newly zero-indegree tasks are pushed onto the ready heap.
3. Idle workers receive `TaskLeaseAssignment` messages immediately over their open `EstablishSession` gRPC stream.

In Go micro-benchmarks, the reactive dispatch loop schedules a 50-task DAG in **0.112 ms/op**, and a 10,000-node execution state in **2.04 ms/op**. Across 20 end-to-end distributed iterations (Go coordinator + Python gRPC worker + WAL persistence), a 50-task sequential DAG completes in **74.11 ms p50** while the `flowforge-engine` binary uses **22.08 MiB** RSS.

## Trade-Offs

Keeping scheduling state in memory means a single active coordinator owns the live DAG, backed by a File WAL or PostgreSQL for crash recovery rather than active-active multi-leader scheduling. For most data and quant research teams, trading multi-master complexity for a 12 MB static binary and sub-millisecond dispatch is a clear win.
