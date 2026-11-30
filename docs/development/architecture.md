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

```
[ Python Client ]          [ Go Coordinator ]           [ Distributed Worker ]
       |                          |                              |
       | 1. Submit DAG JSON Spec  |                              |
       |------------------------->|                              |
       |                          | 2. Parse & Validate Schema   |
       |                          | 3. Build internal/graph      |
       |                          | 4. Kahn's Topo Sort & DFS    |
       |                          | 5. Compute Critical Path     |
       |                          | 6. Compute Merkle Hashes     |
       |                          | 7. Check Cache (Skip Hits)   |
       |                          | 8. Enqueue Ready Max-Heap    |
       |                          |                              |
       |                          | 9. Push TaskLease via gRPC   |
       |                          |----------------------------->|
       |                          |                              | 10. Spawn Subprocess
       |                          |                              | 11. Execute Task Logic
       |                          | 12. Periodic Heartbeat (5s)  |
       |                          |<-----------------------------|
       |                          |                              | 13. Write Output Artifact
       |                          | 14. Report Completion ACK    |
       |                          |<-----------------------------|
       |                          |                              |
       |                          | 15. Decrement Indegrees O(1) |
       |                          | 16. Push Newly Ready to Heap |
       |                          | 17. Dispatch Next Task       |
       |                          |----------------------------->|
```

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

```
[Host / Developer Machine]
       │
       ├── :8080 (REST / Healthcheck)
       │
       ▼
┌────────────────────────── docker-compose bridge network ──────────────────────────┐
│                                                                                  │
│   ┌───────────────────────────┐         gRPC :9090          ┌─────────────────┐  │
│   │  flowforge-engine         │ ◄─────────────────────────► │ flowforge-worker│  │
│   │  (Alpine Distroless OCI)  │                             │ (Python 3.12)   │  │
│   └─────────────┬─────────────┘                             └─────────────────┘  │
│                 │                                                                │
│                 │ TCP :5432 (State sync)                                         │
│                 ▼                                                                │
│   ┌───────────────────────────┐                                                  │
│   │  flowforge-postgres       │                                                  │
│   │  (PostgreSQL 16 Alpine)   │                                                  │
│   └───────────────────────────┘                                                  │
│                                                                                  │
└──────────────────────────────────────────────────────────────────────────────────┘
```

* **Network isolation**: Workers interact with the Engine exclusively through an internal Docker bridge network on gRPC port `9090`.
* **Zero Host Pollution**: All database states and artifacts are maintained in named Docker volumes (`postgres_data`).
