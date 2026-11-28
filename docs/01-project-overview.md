# 01 - Project Overview & Scope

## 1. Executive Summary

**Flowforge** is a distributed, high-performance Directed Acyclic Graph (DAG) workflow execution platform engineered for data-intensive computation and quantitative research workloads. 

Unlike conventional orchestrators (such as Apache Airflow and Dagster) which were designed primarily for long-running batch ETL schedules with minutes-level tolerance for scheduling latency, Flowforge is architected from the ground up to deliver **sub-millisecond scheduling latency**, a **lightweight single-binary control plane (<50 MB RAM)**, and **Bazel-style content-addressed smart caching**.

Flowforge combines a compiled, event-driven Go coordinator with an ergonomic Python SDK, allowing data scientists and quantitative researchers to write idiomatic Python pipelines while benefiting from the raw concurrency, safety, and speed of a systems-grade execution core.

---

## 2. Problem Statement

### 2.1 The Scheduling Latency Penalty
In conventional workflow engines (e.g., Apache Airflow):
* The scheduler loop continuously queries the central database (`SELECT ... FROM task_instance WHERE state = 'scheduled'`) and periodically re-parses DAG definition files on disk.
* Task dispatch latencies consistently range between **2 and 10 seconds** per task transition.
* While acceptable for a nightly data warehouse job running for 4 hours, this latency is crippling for iterative research workflows (e.g., backtesting 100 cross-asset strategies across 20 nodes or evaluating 50 micro-features), where tasks may only execute for a few seconds. A pipeline with 50 sequential or staged tasks spends 80% of its total wall-clock time waiting on the orchestrator rather than computing.

### 2.2 Infrastructure Bloat and Operational Drag
* Setting up a minimal production-like Airflow environment requires running a Webserver, Scheduler, Celery Workers, a Redis/RabbitMQ message broker, and a PostgreSQL database.
* This stack requires gigabytes of memory, complex Docker Compose configurations, and ongoing maintenance.
* Running unit tests locally or reproducing an issue from a remote worker locally requires convoluted mocking or heavyweight local containers.

### 2.3 The "Recompute Everything" Waste
* Data and ML pipelines frequently iterate on terminal or intermediate stages (e.g., tuning a backtest model parameter or tweaking a final reporting format).
* Existing orchestrators have no native awareness of task determinism or content hashing at the engine level. Consequently, engineers are forced to recompute hours of upstream feature engineering or data fetching, or build brittle manual caching layers.

---

## 3. The Flowforge Solution

```
Traditional (Poll-Driven):
[Task 1 Done] -> [Write DB] ... [Wait Poll Interval: 2s-5s] ... [Scheduler Scans DB] -> [Enqueue Redis] -> [Worker Polls] -> [Task 2 Starts]
Total Transition Overhead: ~2,500ms - 8,000ms

Flowforge (Event-Driven Reactive):
[Task 1 Done] -> [gRPC Status Stream] -> [Go Coordinator: O(1) Indegree Decrement] -> [Push gRPC Lease] -> [Worker Task 2 Starts]
Total Transition Overhead: < 10ms
```

1. **Reactive In-Memory Graph Scheduling:** The Go coordinator maintains an in-memory dependency graph. Task completions immediately trigger an $O(1)$ indegree decrement for downstream dependents. When a dependent's indegree reaches zero, it is placed into a ready Priority Queue and streamed directly to an idle worker over a persistent gRPC connection.
2. **Zero-Bloat Single-Binary Control Plane:** The coordinator contains its own queue and scheduler logic. It can run in standalone mode with embedded storage (SQLite) or production mode (PostgreSQL), without needing Redis, RabbitMQ, or Celery.
3. **Content-Addressed Merkle Caching:** Every task calculates a deterministic hash from `(Code AST + Inputs + Configuration + Upstream Artifact Hashes)`. If an identical execution has already completed across the cluster, the coordinator marks the node `CACHED` in sub-milliseconds and passes existing artifacts downstream.
4. **Critical Path Optimization:** Built-in graph analysis prioritizes tasks lying on the longest dependent path of the DAG, preventing bottleneck tasks from starving and minimizing total pipeline makespan.

---

## 4. Target Personas & Workloads

### 4.1 Target Persona
* **Quantitative Researchers & Algorithmic Traders:** Requiring rapid multi-factor backtesting, parameter optimization sweeps, and deterministic data lineage.
* **Data Engineers & ML Infrastructure Engineers:** Building high-throughput, fine-grained ETL pipelines where scheduling latency dominates task execution time.
* **High-Velocity Lean Teams:** Organizations that want distributed execution across 2 to 20 nodes without the operational tax of Kubernetes operators, Redis clusters, or Celery configurations.

### 4.2 Ideal Workload Characteristics
* **Graph Topology:** Multi-stage DAGs with high fan-out (e.g., scatter/gather, parallel factor computation) and strict ordering constraints.
* **Task Duration:** Tasks ranging from sub-second to several minutes, where low dispatch overhead is vital.
* **Artifact Passing:** Tasks producing structured files (Parquet, Arrow, CSV, model weights) that benefit from content-addressed deduplication.

---

## 5. Architectural Comparison Matrix

| Evaluation Dimension | Apache Airflow | Dagster | Temporal | Flowforge |
|---|---|---|---|---|
| **Primary Execution Paradigm** | Polling Scheduler + Message Queue | Asset-Oriented / Daemon Polling | Event-Sourcing State Machine | **Event-Driven Reactive In-Memory Graph** |
| **Control Plane Runtime** | Python (CPython) | Python (CPython) | Go | **Go** |
| **SDK Language** | Python | Python | Multi (Go, TS, Python, Java) | **Python (V1), Go (Native)** |
| **Task Dispatch Latency** | 2,000ms – 10,000ms | 500ms – 2,000ms | 10ms – 50ms | **< 10ms** |
| **Idle Control Plane Footprint** | > 2 GB RAM | > 1 GB RAM | ~200 MB RAM | **< 50 MB RAM** |
| **Required External Daemons** | PostgreSQL + Redis/RabbitMQ | PostgreSQL + Web/Daemon | Database (Cassandra/Postgres) | **Zero (Embedded SQLite) or PostgreSQL** |
| **Content-Addressed Caching** | ❌ No | ⚠️ Partial (Asset Keys) | ❌ No | **✅ Native Merkle DAG Caching** |
| **Dynamic Critical Path** | ❌ Static priority only | ❌ Asset based | ❌ No | **✅ Longest Path Max-Heap Dispatch** |
| **Local Unit Testing (`pytest`)**| ❌ Complex | ⚠️ Moderate | ⚠️ Complex | **✅ Zero-Infra In-Process Runner** |

---

## 6. Scope Boundaries & Non-Goals for Version 1

To maintain engineering discipline and guarantee timely delivery of the core engine, the following items are explicitly categorized as **Non-Goals for V1**:

* **Non-Goal: Heavy GUI / Web Dashboard:** V1 will provide an informative CLI and a lightweight terminal UI / REST observability endpoints, but will not attempt to replicate Airflow's bloated web application.
* **Non-Goal: Multi-Tenant Enterprise RBAC:** V1 targets high-performance research and production execution within a trusted VPC or internal cluster. Authentication will be token-based; complex enterprise LDAP/SAML integrations are deferred.
* **Non-Goal: Arbitrary Dynamic AST Injections:** Workflows must be statically resolvable before submission (or use explicit runtime fan-out operators). Arbitrary dynamic DAG generation via unconstrained Python runtime evaluation inside the coordinator will not be supported for security and determinism.
* **Non-Goal: Kubernetes Custom Resource Definitions (CRDs):** V1 deploys workers as standard systemd processes, Docker containers, or standalone processes, avoiding forced Kubernetes operator dependencies.
