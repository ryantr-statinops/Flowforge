# Internal Code Architecture & Call Flows

This document provides a developer-level breakdown of the internal package structure, cross-module communication boundaries, and concurrency locking strategies within **Flowforge**.

---

## 1. Codebase Package Map

The repository is organized into two primary trees: `engine/` (compiled Go runtime) and `sdk/python/` (client library).

```
Flowforge/
├── engine/                       # Core Go Execution Engine
│   ├── cmd/
│   │   ├── coordinator/          # Main entrypoint: HTTP API + gRPC Server
│   │   └── flowforge/            # Developer CLI tool (submit, replay, status)
│   │
│   ├── api/
│   │   └── proto/                # Protocol Buffers execution contracts
│   │
│   └── internal/
│       ├── graph/                # Pure DSA: Node, Adjacency List, Kahn Sort, DFS
│       ├── scheduler/            # Reactive engine: O(1) indegree decrement, Max-Heap
│       ├── lease/                # Worker registry, 15s lease manager, heartbeat probe
│       ├── cache/                # Cryptographic Merkle DAG hasher and cache index
│       ├── state/                # Relational persistence (SQLite and PostgreSQL drivers)
│       └── storage/              # Content-addressed artifact store (S3, MinIO, FS)
│
└── sdk/python/flowforge/         # Python Client Library & Worker Runtime
    ├── task.py                   # @task decorator & TaskDefinition
    ├── workflow.py               # @workflow decorator & DAG compilation
    ├── ast_hasher.py             # AST bytecode normalization and SHA-256 hasher
    ├── local_runner.py           # In-process topological test runner
    ├── serializer.py             # Canonical JSON DAG serializer
    └── worker/
        ├── daemon.py             # gRPC worker loop connecting to Coordinator
        ├── executor.py           # Subprocess task sandbox spawner
        └── heartbeat.py          # Periodic 5s heartbeat dispatcher
```

---

## 2. End-to-End Workflow Execution Walkthrough

The following trace details the exact sequence of events when a workflow is submitted, scheduled, and executed:

![End-to-End Sequence Call Flow](../assets/sequence-callflow.svg)

*(Source diagram available at [`docs/assets/sequence-callflow.drawio`](../assets/sequence-callflow.drawio))*

### Step Breakdown
1. **Compilation (Python SDK):** `@workflow` collects all child `@task` nodes and parameters, compiling them into the canonical JSON DAG spec.
2. **Ingestion & Validation (`internal/api`):** The Coordinator receives the payload, verifies JSON schema constraints, and invokes `internal/graph`.
3. **Graph Analysis (`internal/graph`):** Kahn's algorithm validates acyclicity. Critical Path dynamic programming computes `CriticalRank` for each node.
4. **Cache Evaluation (`internal/cache`):** Merkle hashes are evaluated. Cached tasks resolve instantly without worker allocation.
5. **Leasing & Dispatch (`internal/lease`):** The Reactive Scheduler matches highest-priority ready tasks to registered workers with matching resource capacities over persistent gRPC streams.
6. **Execution (`sdk/python/worker`):** The worker spawns an isolated subprocess, streams stdout/stderr, and returns output artifact hashes.
7. **Reactive Resolution (`internal/scheduler`):** On completion, only immediate dependents have their indegrees decremented ($O(1)$). Nodes reaching zero indegree are pushed into the ready Max-Heap immediately.

---

## 3. Concurrency Model & Locking Strategy

Flowforge coordinates high-frequency task state changes concurrently across goroutines without blocking worker streams.

### 3.1 Lock Boundaries
* **Graph State (`internal/graph`):** The graph topology is treated as **immutable** once validated. Read operations require zero locks.
* **Execution Context (`internal/scheduler`):** Active mutable state (`RemainingIndegrees`, `ReadyHeap`, active leases) is guarded by a dedicated `sync.Mutex`:
  ```go
  type ExecutionContext struct {
      mu                 sync.Mutex
      remainingIndegrees map[NodeID]int
      readyHeap          *TaskPriorityQueue
      activeLeases       map[NodeID]*TaskLease
  }
  ```
  * Lock hold times are strictly bounded: decrement operations and heap pushes/pops take nanoseconds ($\approx 10\text{ns}-50\text{ns}$).
  * Network I/O and database operations are **never** executed while holding the scheduler lock.

### 3.2 Non-Blocking gRPC Streaming
* Each registered worker maintains a private outbound Go channel (`chan *CoordinatorMessage`).
* The scheduler drops leased assignments into the worker's channel. The gRPC stream handler goroutine reads from this channel and writes to the network, preventing slow network connections from stalling the central scheduler.

---

## 4. Deployment Topology & Container Architecture

Flowforge supports both bare-metal deployment and OCI container deployment managed via Docker Compose:

![Container Network Topology](../assets/container-network.svg)

*(Source diagram available at [`docs/assets/container-network.drawio`](../assets/container-network.drawio))*

* **Network isolation**: Workers interact with the Engine exclusively through an internal Docker bridge network on gRPC port `9090`.
* **Zero Host Pollution**: All database states and artifacts are maintained in named Docker volumes (`postgres_data`).

---

## 5. SDK Execution Policies

The Python SDK mirrors the engine's execution policies for local runs:

- **Retries**: `@task(retries=N)` maps to `RetryPolicy.max_attempts`. The local runner retries generic exceptions with capped exponential backoff; quality gates and timeouts are never retried.
- **Timeouts**: `@task(timeout_seconds=N)` is enforced by the local runner. On the main thread it uses `SIGALRM`; inside worker threads it falls back to a future with a timeout, which cannot kill the running task. The distributed worker sandbox enforces the same deadline on a subprocess.
- **SLA**: `sla_seconds` is carried in `WorkflowMetadata` and evaluated by callers against measured wall-clock time.
- **Lineage**: `LocalRunner.last_merkle_hashes` exposes the Merkle hash per task after each execution, enabling text, JSON, and DOT exports.
- **Delta Lake**: `flowforge.io` exposes optional `read_delta_artifact` and `write_delta_artifact` helpers backed by `deltalake`, with a clear error when the extra is missing.
