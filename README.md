# Flowforge

<p align="center">
  <strong>A zero-bloat, sub-second distributed DAG workflow engine with content-addressed caching.</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Language-Go%20%7C%20Python-00ADD8?style=flat-square" alt="Go and Python" />
  <img src="https://img.shields.io/badge/Architecture-Distributed%20gRPC-blue?style=flat-square" alt="gRPC" />
  <img src="https://img.shields.io/badge/Scheduling-Event--Driven%20In--Memory-success?style=flat-square" alt="Scheduling" />
  <img src="https://img.shields.io/badge/Caching-Content--Addressed%20Merkle%20DAG-orange?style=flat-square" alt="Merkle Caching" />
  <img src="https://img.shields.io/badge/License-MIT-green?style=flat-square" alt="License" />
</p>

---

## ⚡ Why Flowforge?

Modern data engineering and quantitative research workflows suffer from two fundamental bottlenecks in existing orchestrators like Apache Airflow and Dagster:

1. **High Scheduling Latency (2s – 10s per task):** Orchestrators built around polling database queues and re-parsing Python scripts introduce massive overhead. A pipeline with 50 interdependent computation tasks wastes minutes simply waiting for the scheduler loop.
2. **Heavyweight Infrastructure Footprint:** Running Airflow or Dagster requires spinning up multiple containers (Webserver, Scheduler, Celery Workers, Redis/RabbitMQ, PostgreSQL), consuming gigabytes of RAM before executing a single line of application code.

**Flowforge is engineered to solve these exact problems:**

* **Sub-Millisecond Reactive Dispatch (< 10ms):** An in-memory Go coordinator monitors task completions reactively. When an upstream task completes, dependent indegrees decrement immediately and ready tasks stream to waiting workers over persistent gRPC channels with zero database polling lag.
* **Single-Binary Zero-Bloat Control Plane:** The coordinator runs as a single compiled Go binary consuming under **50 MB of RAM**, eliminating Redis, Celery, and daemon bloat.
* **Content-Addressed Smart Caching (Bazel-style for Data):** Tasks compute deterministic Merkle hashes from `(Code AST + Parameters + Upstream Artifact Hashes)`. Unchanged computation nodes are skipped instantly, reusing pre-existing artifacts.
* **Critical-Path-First Scheduling:** Built-in graph algorithms calculate the DAG's critical path (longest execution path) to prioritize worker allocation for bottleneck tasks, minimizing total pipeline wall-clock time (*Makespan*).
* **Pythonic Ergonomics, Native Concurrency:** Define workflows cleanly in Python using decorators (`@task`, `@workflow`), while leaving execution and state management to the high-performance Go runtime.

---

## 🏛️ High-Level Architecture

```
                  +--------------------------------+
                  |           Python SDK           |
                  |  @workflow / @task Decorators  |
                  +---------------+----------------+
                                  |
                                  | Submit DAG JSON Spec
                                  v
+-------------------------------------------------------------------+
|                        Go Coordinator                             |
|                                                                   |
|  +---------------------+   +-----------------------------------+  |
|  |   Graph Engine      |   |   Reactive Scheduler              |  |
|  | - Kahn's Topo Sort  |-->| - O(1) Indegree Decrement         |  |
|  | - DFS Cycle Detect  |   | - Priority Max-Heap (Critical Path|  |
|  | - Merkle Hasher     |   +-----------------+-----------------+  |
|  +---------------------+                     |                    |
|                                              v                    |
|  +-------------------------------------------+-----------------+  |
|  |      Persistent State & Lease Engine (PostgreSQL/SQLite)     |  |
|  +-------------------------------------------------------------+  |
+---------------------------------+---------------------------------+
                                  |
                                  | gRPC Stream (Lease / Heartbeat)
            +---------------------+---------------------+
            |                                           |
            v                                           v
   +------------------+                        +------------------+
   |  Worker Node 01  |                        |  Worker Node 02  |
   | (Python Runtime) |                        | (Python Runtime) |
   | - Task Sandbox   |                        | - Task Sandbox   |
   | - Local Cache    |                        | - Local Cache    |
   +------------------+                        +------------------+
            |                                           |
            +---------------------+---------------------+
                                  |
                                  v
                  +--------------------------------+
                  |  Shared Artifact Store (S3/FS) |
                  |   Content-Addressed Storage    |
                  +--------------------------------+
```

---

## 📊 Comparison Matrix

| Feature / Metric | Apache Airflow | Dagster | Temporal | **Flowforge** |
|---|---|---|---|---|
| **Core Language** | Python | Python | Go / Java / TS | **Go (Engine) + Python (SDK)** |
| **Scheduling Latency** | 2s – 10s (poll-driven) | 500ms – 2s | < 50ms | **< 10ms (event-driven gRPC)** |
| **Control Plane Memory** | > 2 GB – 4 GB | > 1 GB – 2 GB | ~200 MB | **< 50 MB (single binary)** |
| **Infrastructure Deps** | DB + Redis + Celery + Web | DB + Web + Daemons | DB + Elastic/Cassandra | **Single Binary + Embedded/Postgres** |
| **Content-Addressed Cache**| ❌ No | ⚠️ Partial (Asset keys)| ❌ No | **✅ Built-in Merkle Hash Cache** |
| **Critical-Path Priority** | ❌ Static priority only | ❌ Asset-based | ❌ No | **✅ Dynamic DSA Critical Path** |
| **Local Unit Testability** | ❌ Complex (Docker required) | ⚠️ Moderate | ⚠️ Complex | **✅ In-process pytest runner** |

---

## 🚀 Quickstart Teaser

```python
from flowforge import task, workflow

@task(cache=True)
def fetch_market_data(ticker: str) -> str:
    # Heavy ingestion logic
    return f"/data/raw/{ticker}.parquet"

@task(cache=True)
def calculate_factors(data_path: str) -> str:
    # Feature extraction & volatility calculation
    return f"/data/factors/processed.parquet"

@task(resources={"cpu": 4, "ram": "8GB"})
def run_backtest(factors_path: str) -> dict:
    # Execution simulation
    return {"sharpe": 1.94, "max_drawdown": -0.08}

@workflow(name="quant_research_pipeline")
def quant_pipeline(ticker: str = "BTC-USDT"):
    raw = fetch_market_data(ticker)
    factors = calculate_factors(raw)
    result = run_backtest(factors)
    return result

if __name__ == "__main__":
    # Runs locally with zero infrastructure or submits to remote Go coordinator
    quant_pipeline.run(ticker="ETH-USDT")
```

---

## 🎯 Target Performance Benchmarks

| Milestone Benchmark | Target Metric | Target Threshold |
|---|---|---|
| **Graph Topological Sort & Cycle Detect** | 100,000 Nodes | < 250 ms |
| **Task Dispatch Latency (Coordinator $\to$ Worker)** | gRPC Stream | < 5 ms |
| **Throughput (Peak Dispatches)** | Single Coordinator | > 10,000 tasks / sec |
| **Cache Lookup Overhead** | Merkle Hash Query | < 1 ms |
| **Memory Footprint (Idle)** | Go Coordinator | < 35 MB RSS |

---

## 📚 Documentation Index

For exhaustive technical specifications, design decisions, and architectural contracts, see the `docs/` directory:

1. [**01 - Project Overview & Scope**](docs/01-project-overview.md): Core problem, positioning, target workloads, and boundary definitions.
2. [**02 - System Architecture & Protocols**](docs/02-architecture-and-specs.md): Three-tier component contracts, lifecycle state machines, and gRPC definitions.
3. [**03 - DSA Design & Core Algorithms**](docs/03-dsa-design-and-algorithms.md): Pure DSA specifications (Adjacency lists, Kahn's algorithm, DFS cycle detection, and Critical Path analysis).
4. [**04 - Smart Caching & Lineage Model**](docs/04-smart-caching-and-lineage.md): Merkle DAG hashing, content-addressed artifact store, and provenance tracking.
5. [**05 - Roadmap & Engineering Milestones**](docs/05-roadmap-and-milestones.md): Five-phase implementation roadmap with detailed Definition of Done (DoD).

---

## 📄 License

Flowforge is open-source software licensed under the [MIT License](LICENSE).
