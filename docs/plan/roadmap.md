# Flowforge Engineering Roadmap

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

## 3. Detailed Milestone Overview

| Phase | Target Deliverable | Primary Focus | Verification Gate |
|---|---|---|---|
| **Phase 01** | `internal/graph/` package | Pure DSA graph algorithms | 100K node sort $< 250\text{ms}$, 100% test coverage |
| **Phase 02** | `sdk/python/` + Ingestion Server | DSL, AST hasher, validation | Python pytest runner, DAG JSON validation |
| **Phase 03** | `internal/scheduler/` + Workers | gRPC streams, leases, failover | Multi-worker execution, $< 10\text{ms}$ dispatch |
| **Phase 04** | `internal/cache/` + Persistence | Merkle DAG, DB persistence | Zero-compute cache hit, full restart recovery |
| **Phase 05** | `examples/` + Benchmarks | Quant research pipeline | $> 10\times$ faster makespan than Airflow |

---

## 4. Quality & Verification Standards

To guarantee engineering excellence throughout the repository lifecycle:
* **Go Core:** Formatted with `gofmt`, checked with `golangci-lint` (strict), tested with `-race` flag enabled on every CI run.
* **Python SDK:** Formatted with `ruff`, strictly type-checked with `mypy --strict`, verified across Python 3.10, 3.11, and 3.12.
* **Test Coverage:** Minimum 85% branch coverage required for all core packages before merging into `main`.
