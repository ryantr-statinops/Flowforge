# 02 - System Architecture & Protocol Specifications

## 1. High-Level Component Architecture

Flowforge is structured into three decoupled tiers:

```
               [ User / Research Code (Python) ]
                               |
                               | Python SDK (@task, @workflow)
                               v
                     [ Workflow Compiler ]
                               |
                               | HTTP / gRPC Submission (DAG JSON Spec)
                               v
+-------------------------------------------------------------+
|                      Go Coordinator                         |
|                                                             |
|  +-------------------------------------------------------+  |
|  |                    Ingestion API                      |  |
|  | - JSON Schema Validator  - Authentication Middleware  |  |
|  +---------------------------+---------------------------+  |
|                              |                              |
|                              v                              |
|  +-------------------------------------------------------+  |
|  |                   In-Memory Graph                     |  |
|  | - Adjacency List State     - Kahn's Algorithm / Cycle |  |
|  | - Indegree Tracking Table  - Critical Path Computer   |  |
|  +---------------------------+---------------------------+  |
|                              |                              |
|                              v                              |
|  +-------------------------------------------------------+  |
|  |                  Reactive Scheduler                   |  |
|  | - Ready Queue (Max-Heap)   - Worker Resource Matcher  |  |
|  | - Merkle Cache Evaluator   - Lease Lifecycle Manager  |  |
|  +---------------------------+---------------------------+  |
|                              |                              |
|                              v                              |
|  +-------------------------------------------------------+  |
|  |                 State & Persistence                   |  |
|  | - SQLite (Standalone)      - PostgreSQL (Distributed) |  |
|  +-------------------------------------------------------+  |
+------------------------------+------------------------------+
                               |
                               | gRPC Bidirectional Stream
                               | (Register, Lease, Heartbeat, Complete)
                               v
        +----------------------------------------------+
        |                Worker Nodes                  |
        |                                              |
        |  +----------------------------------------+  |
        |  |            Worker Daemon               |  |
        |  | - gRPC Client     - Heartbeat Agent    |  |
        |  | - Resource Probe  - Task Sandbox Spawner| |
        |  +--------------------+-------------------+  |
        |                       |                      |
        |                       v                      |
        |  +----------------------------------------+  |
        |  |          Task Execution Pool           |  |
        |  |  [Subprocess 1]   [Subprocess 2]  ...  |  |
        |  +--------------------+-------------------+  |
        |                       |                      |
        |                       v                      |
        |  +----------------------------------------+  |
        |  |            Artifact Mover              |  |
        |  | - Local File Mount - S3/MinIO Streamer |  |
        |  +----------------------------------------+  |
        +----------------------------------------------+
```

---

## 2. Client Interface (REST API)

Used by the Python SDK, CLI, and integration agents to interact with the Coordinator:

* `POST /v1/workflows`: Submit a new workflow definition payload for validation and scheduling.
* `GET /v1/workflows/{id}`: Retrieve real-time DAG execution state, task progress, and latency metrics.
* `POST /v1/workflows/{id}/cancel`: Signal immediate termination of a running workflow.
* `GET /v1/workflows/{id}/lineage`: Export the content-addressed artifact lineage tree.

---

## 3. Worker Protocol & gRPC Interfaces

The worker-coordinator interaction is strictly managed via bidirectional gRPC streams to eliminate polling overhead and enable instantaneous task assignment.

```protobuf
syntax = "proto3";

package flowforge.v1;

service ExecutionService {
  // Worker registers itself, advertising available resources (CPU, RAM, GPU tags)
  rpc RegisterWorker (WorkerRegistrationRequest) returns (WorkerRegistrationResponse);

  // Persistent bidirectional stream for heartbeats, task leasing, and task state updates
  rpc EstablishSession (stream WorkerMessage) returns (stream CoordinatorMessage);

  // Streaming logs and stdout/stderr from active task executions
  rpc StreamTaskLogs (stream TaskLogChunk) returns (LogAck);
}

message WorkerRegistrationRequest {
  string worker_id = 1;
  string hostname = 2;
  int32 total_cpu_cores = 3;
  int64 total_memory_mb = 4;
  bool gpu_available = 5;
  repeated string tags = 6;
  string version = 7;
}

message WorkerRegistrationResponse {
  bool accepted = 1;
  int32 heartbeat_interval_ms = 2;
  int32 lease_ttl_ms = 3;
}

message WorkerMessage {
  oneof payload {
    Heartbeat heartbeat = 1;
    TaskLeaseAck lease_ack = 2;
    TaskProgressUpdate progress = 3;
    TaskCompletionReport completion = 4;
  }
}

message CoordinatorMessage {
  oneof payload {
    TaskLeaseAssignment lease = 1;
    TaskCancellationOrder cancel = 2;
    HeartbeatAck heartbeat_ack = 3;
  }
}

message TaskLeaseAssignment {
  string lease_id = 1;
  string workflow_id = 2;
  string task_id = 3;
  string entrypoint = 4;
  string params_json = 5;
  int64 lease_expiration_unix_ms = 6;
  map<string, string> input_artifacts = 7; // Artifact name -> storage path / hash
}

message TaskCompletionReport {
  string lease_id = 1;
  string task_id = 2;
  string status = 3; // "SUCCESS" or "FAILED"
  string error_message = 4;
  int64 execution_time_ms = 5;
  map<string, string> output_artifacts = 6; // Artifact name -> content hash
}
```

---

## 4. Worker Lease & Heartbeat Protocol

To guarantee high availability and fault resilience without complex consensus algorithms:

1. **Lease Grant:** When a worker indicates idle capacity matching a ready task's resource profile, the Coordinator grants a `TaskLease` with a strict Time-to-Live (default: `15,000ms`).
2. **Heartbeat Renewal:** While executing, the worker emits heartbeats every `5,000ms`. Each valid heartbeat extends the lease expiration timestamp in the Coordinator's in-memory registry.
3. **Graceful Eviction / Preemption:** If a worker receives an OS interrupt (`SIGTERM`), it signals the coordinator via `WorkerMessage.TaskCompletionReport(status="PREEMPTED")`, releasing the lease immediately.
4. **Crash Detection:** If a worker drops connection and misses two consecutive heartbeats ($> 15,000\text{ms}$), the Coordinator automatically marks the lease expired, updates the task state to `RETRYING`, and reschedules it to the next available worker.

---

## 5. Physical Deployment Topology

Flowforge supports two primary deployment topologies:

1. **Bare-Metal / Developer Local:**
   * Single Go binary coordinator (`flowforge-engine`) running locally with an embedded SQLite database (`WAL` mode).
   * Workers execute as native OS subprocesses or daemon threads on the same physical machine.
   * Suitable for individual quantitative analysts running sub-second research iterations without cloud dependencies.

2. **Containerized Multi-Process / Cluster Mode (Docker & Kubernetes):**
   * Coordinator deployed as an ultra-compact OCI container image (Alpine or Distroless, $<25\text{MB}$).
   * Workers deployed as horizontal OCI containers running Python 3.12 with pre-packaged scientific libraries.
   * Persistence backed by a managed PostgreSQL instance or containerized database.
   * Coordinator and workers communicate across an internal container network via gRPC streams on port `9090`.
