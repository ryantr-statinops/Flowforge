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

## Why Flowforge?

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

## High-Level Architecture

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
    <img alt="Flowforge High-Level Architecture" src="docs/assets/architecture-dark.svg" width="100%">
  </picture>
</p>

<p align="center">
  <em>High-level architecture diagram. Editable via draw.io in <a href="docs/assets/architecture.drawio">docs/assets/architecture.drawio</a>.</em>
</p>

---

## Comparison Matrix

| Feature / Metric | Apache Airflow | Dagster | Temporal | **Flowforge** |
|---|---|---|---|---|
| **Core Language** | Python | Python | Go / Java / TS | **Go (Engine) + Python (SDK)** |
| **Scheduling Latency** | 2s – 10s (poll-driven) | 500ms – 2s | < 50ms | **< 10ms (event-driven gRPC)** |
| **Control Plane Memory** | > 2 GB – 4 GB | > 1 GB – 2 GB | ~200 MB | **< 50 MB (single binary)** |
| **Infrastructure Deps** | DB + Redis + Celery + Web | DB + Web + Daemons | DB + Elastic/Cassandra | **Single Binary + Embedded/Postgres** |
| **Content-Addressed Cache**| No | Partial (Asset keys) | No | **Built-in Merkle Hash Cache** |
| **Critical-Path Priority** | Static priority only | Asset-based | No | **Dynamic DSA Critical Path** |
| **Local Unit Testability** | Complex (Docker required) | Moderate | Complex | **In-process pytest runner** |

---

## Quickstart Teaser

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

## Target Performance Benchmarks

| Milestone Benchmark | Target Metric | Target Threshold |
|---|---|---|
| **Graph Topological Sort & Cycle Detect** | 100,000 Nodes | < 250 ms |
| **Task Dispatch Latency (Coordinator $\to$ Worker)** | gRPC Stream | < 5 ms |
| **Throughput (Peak Dispatches)** | Single Coordinator | > 10,000 tasks / sec |
| **Cache Lookup Overhead** | Merkle Hash Query | < 1 ms |
| **Memory Footprint (Idle)** | Go Coordinator | < 35 MB RSS |

---

## Documentation Index

Explore the comprehensive technical specifications and implementation roadmaps in the [Documentation Hub](docs/README.md):

* **System Specifications ([docs/specs](docs/specs/README.md)):**
  1. [**01 - Project Overview & Scope**](docs/specs/01-project-overview.md): Core problem, positioning, target workloads, and boundary definitions.
  2. [**02 - System Architecture & Protocols**](docs/specs/02-system-architecture.md): Three-tier component contracts, lifecycle state machines, and gRPC definitions.
  3. [**03 - DSA Design & Core Algorithms**](docs/specs/03-dsa-and-scheduling.md): Pure DSA specifications (Adjacency lists, Kahn's algorithm, DFS cycle detection, and Critical Path analysis).
  4. [**04 - Data Model & Schemas**](docs/specs/04-data-model-and-schema.md): Relational state tables, state machine transitions, and canonical DAG JSON schema.
  5. [**05 - Smart Caching & Lineage Model**](docs/specs/05-caching-and-lineage.md): Merkle DAG hashing vector, zero-compute cache evaluation, and artifact provenance.
  6. [**06 - Architecture Decision Records (ADRs)**](docs/specs/06-decisions-and-tradeoffs.md): Foundational technical trade-offs and rationale.

* **Engineering Plans & Milestones ([docs/plan](docs/plan/README.md)):**
  * [**Engineering Roadmap**](docs/plan/roadmap.md): High-level 5-phase timeline and release targets.
  * [**Phase Execution Worklogs**](docs/plan/phases/README.md): Detailed task breakdowns, test matrices, and Definition of Done for each sprint.

---

## License

Flowforge is open-source software licensed under the [MIT License](LICENSE).
