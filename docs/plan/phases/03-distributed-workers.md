# Phase 03: Distributed Workers & gRPC Leasing

## 1. Objectives & Scope

The objective of **Phase 03** is to enable robust distributed task execution across multiple independent worker nodes:
1. Define the gRPC protocol (`execution.proto`) for registration, bidirectional streaming, task leasing, and heartbeats.
2. Build the Go Reactive Scheduler and Lease Lifecycle Manager with automated 15-second TTL expiration.
3. Build the Python Worker Daemon that registers with the coordinator, receives leased tasks, and executes them in isolated subprocess sandboxes.
4. Verify crash resilience: when a worker process terminates abruptly, its tasks are re-queued within 15 seconds without data loss.

---

## 2. File Tree & Component Deliverables

```text
engine/
├── api/
│   └── proto/
│       └── execution.proto       # gRPC service and message definitions
├── internal/
│   ├── scheduler/
│   │   ├── scheduler.go          # Reactive event-driven scheduler engine
│   │   └── matcher.go            # Worker capacity & resource profile matcher
│   ├── lease/
│   │   ├── lease_manager.go      # Lease lifecycle, TTL tracking, and heartbeat validator
│   │   └── registry.go           # Active worker registration table
│   └── server/
│       └── grpc_server.go        # gRPC ExecutionService implementation

sdk/python/
└── flowforge/
    └── worker/
        ├── daemon.py             # Worker daemon connecting to coordinator gRPC
        ├── executor.py           # Subprocess task sandbox and isolation runner
        └── heartbeat.py          # Background heartbeat loop (5s interval)
```

---

## 3. Granular Task Checklist

- [x] **Task 3.1: Protocol Buffers Definition & Code Generation (`engine.proto`)**
  - [x] Define `RegisterWorker`, `EstablishSession`, and `StreamTaskLogs` RPCs.
  - [ ] Generate Go bindings via `protoc-gen-go` and `protoc-gen-go-grpc` *(deferred post-v0.1.0; runtime uses `JSONCodec{}` and CI validates `.proto` schema)*.
  - [ ] Generate Python bindings via `grpcio-tools` *(deferred post-v0.1.0; runtime uses JSON over gRPC)*.

- [x] **Task 3.2: Worker Registry & Lease Manager (`registry.go`)**
  - [x] Track active worker capacity (CPU cores, memory MB, tags).
  - [x] Implement `GrantLease(taskID, workerID, ttl)` with default 15-second TTL.
  - [x] Implement `RenewLease(workerID)` on heartbeat arrival.
  - [x] Background reaper goroutine: Detect expired leases and emit reassignment events.

- [x] **Task 3.3: Reactive Go Scheduler (`manager.go`)**
  - [x] Listen to task completion events: decrement dependent indegrees in $O(1)$.
  - [x] Push newly ready tasks into the Priority Max-Heap.
  - [x] Match ready tasks to idle workers and push leases over persistent gRPC streams.

- [x] **Task 3.4: Python Worker Daemon & Sandbox (`agent.py`)**
  - [x] Establish bidirectional gRPC stream to Coordinator.
  - [ ] Receive `TaskLeaseAssignment`, spawn dedicated subprocess sandbox for execution *(deferred post-v0.1.0; v0.1.0 executes tasks in-process)*.
  - [x] Stream stdout/stderr chunks and emit `TaskCompletionReport`.
  - [ ] Handle `SIGTERM` signals: emit preemption notice and release lease cleanly *(deferred post-v0.1.0)*.

- [x] **Task 3.5: Containerized Worker & Multi-Process Stack (`Dockerfile.worker`, `docker-compose.yml`)**
  - [x] Build OCI container image for Python Worker.
  - [x] Validate automated worker discovery and registration inside isolated container bridge network.
  - [ ] Run containerized crash failover test: simulate `docker stop` / `docker kill` on worker container *(deferred post-v0.1.0; lease expiration tested in `TestRegistryLeaseExpiration`)*.

---

## 4. Test Matrix & Edge Cases

| Test Case Name | Scenario | Expected Behavior |
|---|---|---|
| `test_concurrent_multi_worker_execution` | 20 tasks, 3 workers | Tasks distributed across workers according to priority and resources |
| `test_worker_crash_failover` | Worker process killed via `SIGKILL` | Coordinator expires lease in 15s; task re-assigned to remaining worker |
| `test_worker_graceful_preemption` | Worker receives `SIGTERM` | Worker sends `PREEMPTED` ACK; task re-queued immediately without waiting for TTL |
| `test_scheduling_dispatch_latency` | Task A finishes $\to$ Task B starts | Dispatch latency measured at $< 10\text{ms}$ over local network |

---

## 5. Definition of Done (DoD)

1. `engine` and `sdk` build cleanly with generated gRPC bindings.
2. A distributed workflow executes across at least 3 separate worker processes concurrently.
3. Killing a worker mid-execution results in automated task recovery and successful workflow completion.
4. End-to-end task dispatch latency verified at $< 10\text{ms}$.
