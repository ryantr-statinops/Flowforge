# 04 - Data Model & Schemas

## 1. Relational Database Schema (PostgreSQL; standalone mode uses FileWALStore)

Flowforge stores persistent cluster state and execution history in PostgreSQL for distributed mode. In standalone mode, the coordinator uses a zero-CGo append-only JSONL write-ahead log (`flowforge.wal.jsonl`) that records `WorkflowRecord` and `TaskCheckpoint` entries. The schema below is the canonical PostgreSQL schema; the coordinator currently persists workflow and task checkpoint records.

```sql
-- Workflows table: Tracks submitted workflow specifications and global lifecycle
CREATE TABLE workflows (
    workflow_id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    version VARCHAR(32) NOT NULL,
    partition_key VARCHAR(128), -- Optional slice key (e.g., business_date=2026-12-01)
    status VARCHAR(32) NOT NULL DEFAULT 'SUBMITTED', -- SUBMITTED, RUNNING, COMPLETED, FAILED, CANCELLED
    concurrency_limit INT NOT NULL DEFAULT 32,
    raw_spec_json TEXT NOT NULL,
    error_message TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP WITH TIME ZONE,
    finished_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_workflows_status ON workflows(status);
CREATE INDEX idx_workflows_partition ON workflows(name, partition_key);

-- Tasks table: Represents individual task nodes within a workflow run
CREATE TABLE tasks (
    task_instance_id VARCHAR(128) PRIMARY KEY, -- {workflow_id}:{task_id}
    workflow_id VARCHAR(64) NOT NULL REFERENCES workflows(workflow_id) ON DELETE CASCADE,
    task_id VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING', -- PENDING, READY, LEASED, RUNNING, SUCCESS, FAILED, CACHED
    merkle_hash VARCHAR(64) NOT NULL,
    operator VARCHAR(64) NOT NULL,
    entrypoint VARCHAR(256) NOT NULL,
    params_json TEXT NOT NULL,
    dependencies_json TEXT NOT NULL, -- JSON array of parent task_ids
    priority INT NOT NULL DEFAULT 0,
    critical_rank BIGINT NOT NULL DEFAULT 0,
    attempt_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    error_message TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP WITH TIME ZONE,
    finished_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_tasks_workflow ON tasks(workflow_id);
CREATE INDEX idx_tasks_status ON tasks(status);
CREATE INDEX idx_tasks_merkle ON tasks(merkle_hash);

-- Task Leases table: Tracks temporary leases held by worker nodes
CREATE TABLE task_leases (
    lease_id VARCHAR(64) PRIMARY KEY,
    task_instance_id VARCHAR(128) NOT NULL REFERENCES tasks(task_instance_id) ON DELETE CASCADE,
    worker_id VARCHAR(64) NOT NULL,
    granted_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    heartbeat_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_leases_expires ON task_leases(expires_at);

-- Artifacts table: Content-addressed tracking of outputs produced by tasks
CREATE TABLE artifacts (
    artifact_id VARCHAR(64) PRIMARY KEY, -- SHA256 of the artifact content
    task_instance_id VARCHAR(128) NOT NULL REFERENCES tasks(task_instance_id) ON DELETE CASCADE,
    name VARCHAR(128) NOT NULL,
    uri VARCHAR(512) NOT NULL, -- s3://..., file://...
    size_bytes BIGINT NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_artifacts_checksum ON artifacts(checksum);

-- Lineage Events table: Tamper-evident audit trail for data reproducibility
CREATE TABLE lineage_events (
    event_id VARCHAR(64) PRIMARY KEY,
    workflow_id VARCHAR(64) NOT NULL,
    task_id VARCHAR(64) NOT NULL,
    task_merkle_hash VARCHAR(64) NOT NULL,
    input_artifacts_json TEXT NOT NULL, -- Array of {name, checksum, uri}
    output_artifacts_json TEXT NOT NULL, -- Array of {name, checksum, uri}
    git_commit VARCHAR(64),
    worker_id VARCHAR(64) NOT NULL,
    duration_ms BIGINT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_lineage_merkle ON lineage_events(task_merkle_hash);
```

---

## 2. State Machine Contracts & Invariants

### 2.1 Workflow & Task Lifecycles

Both Workflow Instance and Task Instance lifecycles are modeled as deterministic finite state machines, ensuring reliable execution, Merkle cache evaluation, and crash recovery:

![Workflow and Task Lifecycle State Machines](../assets/lifecycle-state-machines.svg)

*(Source diagram available at [`docs/assets/lifecycle-state-machines.drawio`](../assets/lifecycle-state-machines.drawio))*

---

## 3. Canonical DAG JSON Specification

The canonical JSON specification compiled by the Python SDK and accepted by the Go Coordinator API:

```json
{
  "$schema": "https://flowforge.dev/schemas/v1/workflow.json",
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
