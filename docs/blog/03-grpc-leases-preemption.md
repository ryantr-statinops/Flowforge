# gRPC Leases, Heartbeats, and Worker Preemption

Fast scheduling only helps if the system remains predictable when workers crash, hang, or get preempted. Flowforge coordinates distributed Python workers (`sdk/python/src/flowforge/worker/agent.py`) from the Go control plane using explicit time-bounded leases.

## Session Lifecycle

1. **Registration (`RegisterWorker`):** Each worker authenticates with a bearer token (propagated via `Authorization` metadata) and advertises its CPU cores, memory, and tags.
2. **Bidirectional Stream (`EstablishSession`):** The worker opens a persistent gRPC stream to receive `TaskLeaseAssignment` messages and send heartbeats and `TaskCompletionReport` events.
3. **Subprocess Isolation (`sandbox.py`):** Each task runs in a dedicated subprocess so memory leaks or native crashes do not corrupt the long-lived worker daemon. Stdout/stderr chunks stream back via `StreamTaskLogs` with an `X-Trace-Id` / `x-trace-id` correlation ID.

## Failure Modes Verified by Chaos Drills

Flowforge's P3 operational reliability suite tests four failure scenarios directly against the compiled Go engine and Python workers:

- **Worker `SIGKILL` Mid-Task:** When a worker dies silently, its 15-second lease expires in the coordinator's background reaper, and the task is re-queued and dispatched to a surviving worker.
- **Graceful Preemption (`SIGTERM`):** On `SIGTERM`, the worker emits a `PREEMPTED` completion notice so the coordinator requeues the task immediately without waiting for the 15-second TTL.
- **Late Reports After Expiry:** If a stalled worker reports completion after its lease has expired and been reassigned, the coordinator rejects the stale lease ownership.
- **Coordinator Restart Recovery:** Restarting `flowforge-engine` replays the File WAL or PostgreSQL repository, restoring active tasks and preserving terminal (`COMPLETED`) workflow snapshots as non-active, queryable state.

## Trade-Offs

Using JSON-over-gRPC (`JSONCodec{}`) kept the Go/Python boundary simple and debuggable during v0.1.0 while CI validates `.proto` contracts. Migrating to generated Protobuf bindings (`make proto`) remains a clean drop-in upgrade when binary wire efficiency becomes a bottleneck.
