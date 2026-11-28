# 05 - Roadmap & Engineering Milestones

## 1. Engineering Philosophy & Phasing Strategy

Flowforge adheres to a strict **"Algorithms before Abstractions"** and **"Milestone-Driven"** execution strategy. We do not attempt to write the entire distributed architecture in one monolithic sweep. 

Instead, the project progresses through five disciplined phases where each phase delivers a fully verified, benchmarked, and self-contained subsystem with explicit acceptance criteria.

---

## 2. Five-Phase Implementation Roadmap

```
+------------------------------------------------------------------------+
| Phase 01: Graph Core & Pure DSA (Go)                                   |
| - Custom Adjacency List  - Kahn's Algorithm  - 3-Color DFS Cycle Trace |
| - Dynamic Critical Path  - Priority Max-Heap - 100K Node Benchmarks    |
+-----------------------------------+------------------------------------+
                                    |
                                    v
+------------------------------------------------------------------------+
| Phase 02: Python SDK & Control Plane API                               |
| - @task & @workflow DSL  - AST Code Normalizer - JSON Schema Spec      |
| - Go Ingestion Server    - In-Process Local Runner for pytest          |
+-----------------------------------+------------------------------------+
                                    |
                                    v
+------------------------------------------------------------------------+
| Phase 03: Distributed Workers & gRPC Leasing                           |
| - Bidirectional gRPC     - Worker Heartbeats & Leases (TTL 15s)        |
| - Subprocess Task Pool   - Preemption & Crash Recovery                 |
+-----------------------------------+------------------------------------+
                                    |
                                    v
+------------------------------------------------------------------------+
| Phase 04: Smart Caching & Persistent State                             |
| - Merkle DAG Hasher      - SQLite / PostgreSQL State Engine            |
| - S3/MinIO Artifact Store- Failure Replay & Lineage Audit Export       |
+-----------------------------------+------------------------------------+
                                    |
                                    v
+------------------------------------------------------------------------+
| Phase 05: Flagship Quant Pipeline & Benchmark Suite                    |
| - Multi-Asset Research   - Head-to-head vs Airflow Latency Benchmarks  |
| - Production Hardening   - Open Source v1.0 Release                    |
+------------------------------------------------------------------------+
```

---

## 3. Detailed Milestone Specifications & Definition of Done

### 🎯 Phase 01: Graph Core & Pure DSA (Go)
* **Goal:** Build a dependency-free, high-speed directed graph package in Go.
* **Key Deliverables:**
  * `internal/graph/graph.go`: Graph, Node, dual-adjacency lists.
  * `internal/graph/topo.go`: Kahn's Topological Sorting algorithm ($O(V+E)$).
  * `internal/graph/cycle.go`: 3-Color DFS cycle detection with diagnostic path tracing.
  * `internal/graph/critical_path.go`: Dynamic programming Critical Path calculator.
  * `internal/graph/priority_queue.go`: Max-Heap priority queue for ready tasks.
* **Definition of Done (DoD):**
  * 100% unit test coverage over graph permutations (trees, diamonds, disconnected subgraphs, cycles).
  * Benchmark results demonstrating 100,000 nodes topological sort completed in $< 250\text{ms}$.
  * Zero memory allocations on the reactive indegree decrement hot path.

---

### 🎯 Phase 02: Python SDK & Control Plane API
* **Goal:** Establish developer-facing ergonomics and the submission contract.
* **Key Deliverables:**
  * `sdk/python/flowforge/task.py`: `@task` and `@workflow` decorators.
  * `sdk/python/flowforge/ast_hasher.py`: AST parsing and whitespace/comment normalization.
  * `sdk/python/flowforge/local_runner.py`: In-process execution runner for `pytest` unit tests without daemons.
  * `engine/cmd/coordinator/main.go`: Go HTTP REST API server for workflow submission.
* **Definition of Done (DoD):**
  * Users can define a 10-task workflow in Python and execute it directly via `pytest` locally.
  * Workflows compile to valid JSON schema matching `docs/02-architecture-and-specs.md`.
  * The Go coordinator reconstructs, validates, and rejects invalid/cyclic graphs with detailed error payloads.

---

### 🎯 Phase 03: Distributed Workers & gRPC Leasing
* **Goal:** Enable reliable, distributed execution across multiple independent worker nodes.
* **Key Deliverables:**
  * `engine/api/proto/execution.proto`: gRPC service definitions.
  * `engine/internal/scheduler/`: Reactive scheduler listening to worker availability.
  * `engine/internal/lease/`: Lease lifecycle manager with automated TTL expiration.
  * `sdk/python/flowforge/worker/`: Python worker daemon executing tasks in isolated subprocess pools.
* **Definition of Done (DoD):**
  * A single workflow with 20 parallel tasks executes across 3 distributed worker processes.
  * Abruptly killing a worker process (`kill -9`) triggers lease expiration within 15 seconds, automatically reassigning pending tasks to surviving workers.
  * Dispatch latency between task completion and downstream start measured at $< 10\text{ms}$.

---

### 🎯 Phase 04: Smart Caching & Persistent State
* **Goal:** Eliminate duplicate computation and ensure durable state across coordinator restarts.
* **Key Deliverables:**
  * `engine/internal/cache/`: Merkle DAG cryptographic hasher and cache lookup table.
  * `engine/internal/state/`: Database abstraction layer with SQLite (standalone) and PostgreSQL (cluster) drivers.
  * `engine/internal/storage/`: S3 / MinIO content-addressed artifact repository.
  * CLI tool `flowforge replay --run-id <ID> --task <NAME>` for instantaneous local debugging.
* **Definition of Done (DoD):**
  * Re-running an identical workflow skips 100% of computational tasks, completing in $< 50\text{ms}$ with status `CACHED`.
  * Modifying parameters of task 5 only triggers re-execution of task 5 and its direct downstream dependents; upstream tasks 1-4 remain cached.
  * Full coordinator restart (`kill -9` and relaunch) resumes running workflows without data loss.

---

### 🎯 Phase 05: Flagship Quant Pipeline & Benchmark Suite
* **Goal:** Prove real-world utility and publish reproducible performance benchmarks against Airflow.
* **Key Deliverables:**
  * `examples/quant_factor_pipeline/`: Real-world quantitative research pipeline (market data ingestion, feature extraction, cross-asset volatility backtest, reporting).
  * `benchmarks/airflow_comparison/`: Automated benchmark test suite comparing makespan, CPU utilization, and task dispatch latency against Apache Airflow 2.10+.
  * Production documentation and quickstart tutorials.
* **Definition of Done (DoD):**
  * Flowforge achieves $> 10\times$ faster makespan on pipelines with sub-5-second tasks compared to Airflow.
  * Single Go coordinator binary operates stably under 50 MB RSS during 1,000 concurrent task executions.
  * Release tagged `v1.0.0` on GitHub.

---

## 4. Quality & Verification Standards

To guarantee engineering excellence throughout the repository lifecycle:
* **Go Core:** Formatted with `gofmt`, checked with `golangci-lint` (strict), tested with `-race` flag enabled on every CI run.
* **Python SDK:** Formatted with `ruff`, strictly type-checked with `mypy --strict`, verified across Python 3.10, 3.11, and 3.12.
* **Test Coverage:** Minimum 85% branch coverage required for all core packages before merging into `main`.
