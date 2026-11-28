# 02 - System Architecture & Protocol Specifications

## 1. High-Level Component Architecture

Flowforge is structured into three discrete, decoupled tiers:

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

## 2. Workflow Specification Contract (DAG JSON Schema)

When a workflow is defined in Python, the SDK compiles the graph into a canonical, language-neutral JSON payload before transmitting it to the coordinator.

```json
{
  "workflow_id": "wf_quant_backtest_20261128_01",
  "name": "multi_factor_cross_asset_backtest",
  "version": "1.0.0",
  "metadata": {
    "owner": "quant_team",
    "git_commit": "e81f82c",
    "created_at": "2026-11-28T10:45:00Z"
  },
  "concurrency_limit": 32,
  "tasks": [
    {
      "task_id": "fetch_ohlcv_binance",
      "operator": "python_function",
      "entrypoint": "tasks.ingest:fetch_data",
      "params": {
        "exchange": "binance",
        "symbols": ["BTCUSDT", "ETHUSDT"],
        "interval": "1m"
      },
      "dependencies": [],
      "resources": {
        "cpu_cores": 1,
        "memory_mb": 1024,
        "gpu_required": false
      },
      "cache_policy": {
        "enabled": true,
        "key_strategy": "content_addressed"
      },
      "retry_policy": {
        "max_attempts": 3,
        "backoff_initial_ms": 1000,
        "backoff_multiplier": 2.0
      },
      "timeout_seconds": 300
    },
    {
      "task_id": "compute_volatility_factors",
      "operator": "python_function",
      "entrypoint": "tasks.factors:compute_vol",
      "params": {
        "windows": [14, 30, 90]
      },
      "dependencies": ["fetch_ohlcv_binance"],
      "resources": {
        "cpu_cores": 4,
        "memory_mb": 4096,
        "gpu_required": false
      },
      "cache_policy": {
        "enabled": true,
        "key_strategy": "content_addressed"
      },
      "retry_policy": {
        "max_attempts": 2,
        "backoff_initial_ms": 2000,
        "backoff_multiplier": 2.0
      },
      "timeout_seconds": 600
    }
  ]
}
```

---

## 3. Lifecycle State Machines

### 3.1 Workflow Lifecycle
```
[ SUBMITTED ]
      |
      v
[ VALIDATING ] ---> (Cycle / Schema Error) ---> [ REJECTED ]
      |
      v (Topological Sort Verified)
[ RUNNING ]
      |
      +---> All terminal tasks SUCCESS  ---> [ COMPLETED ]
      |
      +---> Fatal task failure (no retry) -> [ FAILED ]
      |
      +---> User cancel signal ---------> [ CANCELLED ]
```

### 3.2 Task Instance Lifecycle
```
                 [ PENDING ] (Awaiting upstream dependencies)
                      |
                      | Upstream tasks complete (Remaining indegree = 0)
                      v
             [ CACHE_EVALUATION ]
               /              \
              / (Cache Hit)    \ (Cache Miss)
             v                  v
        [ CACHED ]          [ READY ] (Enqueued in Priority Max-Heap)
                                |
                                | Leased to idle worker via gRPC
                                v
                            [ LEASED ]
                                |
                                | Worker sends execution ACK
                                v
                            [ RUNNING ]
                            /         \
            (Process Success)          (Worker Crash / Timeout / Exception)
                    /                   \
                   v                     v
              [ SUCCESS ]            [ EVALUATE_RETRY ]
                                       /            \
                       (Retries Remaining)    (Retries Exhausted)
                                     /                \
                                    v                  v
                             [ RETRYING ]          [ FAILED ]
                                    |
                           (Backoff elapsed)
                                    v
                               [ READY ]
```

---

## 4. Communication Protocol & RPC Interfaces

Flowforge separates control plane operations into two distinct communication models:

### 4.1 Client Interface (REST / HTTP)
Used by the Python SDK, CLI, and external services to interact with the Coordinator:
* `POST /v1/workflows`: Submit a new workflow definition payload.
* `GET /v1/workflows/{id}`: Retrieve real-time DAG execution state, task progress, and latency metrics.
* `POST /v1/workflows/{id}/cancel`: Signal immediate termination of a running workflow.
* `GET /v1/workflows/{id}/lineage`: Export the content-addressed artifact lineage tree.

### 4.2 Worker Communication (gRPC Protocol)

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

## 5. Worker Lease & Heartbeat Protocol

To guarantee high availability and fault resilience without complex consensus algorithms:

1. **Lease Grant:** When a worker indicates idle capacity matching a ready task's resource profile, the Coordinator grants a `TaskLease` with a strict Time-to-Live (default: `15,000ms`).
2. **Heartbeat Renewal:** While executing, the worker emits heartbeats every `5,000ms`. Each valid heartbeat extends the lease expiration timestamp in the Coordinator's in-memory registry.
3. **Graceful Eviction / Preemption:** If a worker receives an OS interrupt (`SIGTERM`), it signals the coordinator via `WorkerMessage.TaskCompletionReport(status="PREEMPTED")`, releasing the lease immediately.
4. **Crash Detection:** If a worker drops connection and misses two consecutive heartbeats ($> 15,000\text{ms}$), the Coordinator automatically marks the lease expired, updates the task state to `RETRYING`, and reschedules it to the next available worker.
