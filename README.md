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
  <a href="https://github.com/ryantr-statinops/Flowforge/actions/workflows/ci.yml"><img src="https://github.com/ryantr-statinops/Flowforge/actions/workflows/ci.yml/badge.svg" alt="CI Status" /></a>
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
* **Pythonic Ergonomics, Native Concurrency:** Define workflows cleanly in Python using decorators (`@task`, `@workflow`), with built-in support for `Partition` backfills, fail-fast `@quality_gate` checks, and Rust-backed columnar data tools (`Polars`, `DuckDB`, `Delta Lake`).

---

## The Solution: Event-Driven vs. Poll-Driven

Traditional orchestrators impose a severe scheduling latency penalty between consecutive tasks due to periodic database polling and message broker roundtrips. Flowforge replaces database polling with an in-memory reactive scheduler connected to workers via persistent gRPC streams:

<p align="center">
  <img alt="Traditional Poll-Driven vs Flowforge Reactive Latency" src="docs/assets/scheduling-latency-comparison.svg" width="100%">
</p>

* **Traditional (Poll-Driven):** `Task 1 Done` $\to$ `Write DB` $\to$ `Wait Poll Interval (2s-5s)` $\to$ `Scan DB` $\to$ `Enqueue Redis` $\to$ `Worker Polls` $\to$ **Total Overhead: ~2,500ms - 8,000ms**.
* **Flowforge (Event-Driven):** `Task 1 Done` $\to$ `gRPC Stream ACK` $\to$ `O(1) Indegree Decrement` $\to$ `Push gRPC Lease` $\to$ **Total Overhead: < 10ms**.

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
| **Infrastructure Deps** | DB + Redis + Celery + Web | DB + Web + Daemons | DB + Elastic/Cassandra | **Single Binary + File WAL/Postgres** |
| **Content-Addressed Cache**| No | Partial (Asset keys) | No | **Built-in Merkle Hash Cache** |
| **Critical-Path Priority** | Static priority only | Asset-based | No | **Dynamic DSA Critical Path** |
| **Local Unit Testability** | Complex (Docker required) | Moderate | Complex | **In-process pytest runner** |

---

## Showcase Demo

Run the five-minute local demo (no Docker required):

```bash
make demo
```

It executes a BTC-USD research pipeline, shows cold versus warm Merkle cache timings, partial invalidation, a three-partition backfill, a failing quality gate, and the resulting lineage tree. See [examples/showcase_demo](examples/showcase_demo/README.md) for the walkthrough, or replay the terminal recording:

```bash
asciinema play examples/showcase_demo/demo.cast
```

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

### Docker Quickstart (Full Stack)

To run the complete isolated stack (Go Control Plane, PostgreSQL, and Python Worker):

```bash
# Clone and spin up full environment
git clone https://github.com/ryantr-statinops/Flowforge.git
cd Flowforge
docker compose up -d

# Verify services status
docker compose ps

# Follow logs
docker compose logs -f
```

---

## Performance Benchmarks

| Milestone Benchmark | Target Metric | Target Threshold | Measured |
|---|---|---|---|
| **Graph Topological Sort & Critical Path** | 100,000 Nodes | < 250 ms | **4.39 ms/op** (`9 allocs/op`) |
| **Ready Heap Push/Pop** | 100,000 Operations | Zero Heap Alloc | **15.60 ms/op** (`0 B/op`, `0 allocs/op`) |
| **Reactive Dispatch Loop** | 50-Task DAG | < 5 ms | **0.112 ms/op** |
| **Execution State Dispatch** | 10,000 Nodes | < 10 ms | **2.04 ms/op** |
| **50-Task Distributed Cold Run (20 iter)** | End-to-End gRPC | — | **74.11 ms p50** / 90.46 ms p95 |
| **50-Task Distributed Warm Cache (20 iter)** | 100% Merkle Hit | — | **57.35 ms p50** / 63.85 ms p95 |
| **Control-Plane Memory (`flowforge-engine`)** | Resident Set Size | < 50 MB | **22.08 MiB** |
| **Coordinator Static Binary** | `CGO_ENABLED=0` | < 25 MB | **12 MB** |

Reproduce the 50-task distributed benchmark and inspect host environment details in [benchmarks/airflow_comparison/results/summary.md](benchmarks/airflow_comparison/results/summary.md) via `./benchmarks/airflow_comparison/run_benchmarks.sh`.

---

## Case Study: Design Trade-Offs

Flowforge is built around a single question: *what does a workflow orchestrator look like if scheduling state stays in memory and workers push completions over persistent streams?*

| Decision | Chosen Approach | Trade-Off & Rationale |
|---|---|---|
| **Control Plane State** | In-memory Go DAG + File WAL / PostgreSQL | Sub-millisecond dispatch (`0.112 ms/op`) without DB polling; assumes a single active coordinator rather than multi-leader HA. |
| **gRPC Serialization** | JSON-over-gRPC (`JSONCodec{}`) | Zero `protoc` build friction during rapid iteration while keeping `.proto` contracts validated in CI; Protobuf codegen is deferred post-v0.1.0. |
| **Task Caching** | Python AST + params + upstream hashes | Deterministic content-addressed skips without manual cache keys; requires deterministic pure-function task inputs. |
| **Worker Isolation** | Per-task subprocess sandbox + 15s leases | Prevents worker memory leaks and isolates crashes; adds subprocess startup overhead on cold tasks. |
| **Observability** | Label-free Prometheus `/metrics` + `X-Trace-Id` | Constant-cardinality metrics and end-to-end log correlation without time-series explosion. |

---

## Lessons Learned

1. **Terminal recovery semantics matter as much as active recovery:** Early WAL/PostgreSQL recovery reloaded only active workflows, causing completed workflows to vanish or risk re-dispatch after a coordinator restart. Persisting and reloading terminal snapshots keeps `COMPLETED` state queryable without re-running tasks.
2. **Client polling dominates micro-benchmarks unless separated from scheduler latency:** While the in-memory Go scheduler dispatches a 50-task DAG in `0.112 ms/op`, end-to-end HTTP submit-and-poll loops still reflect client round-trip and WAL persistence overhead (`57.35 ms p50` warm vs `74.11 ms p50` cold).
3. **Fail-closed defaults prevent silent misconfiguration:** Requiring explicit `FLOWFORGE_AUTH_TOKEN` (or explicit local opt-in) caught unauthenticated gRPC/HTTP paths early in E2E and benchmark harnesses.

## Technical Articles

* [The Go In-Memory DAG Scheduler and Zero-Allocation Ready Heap](docs/blog/01-go-dag-scheduler.md)
* [Content-Addressed Merkle Caching for Data Pipelines](docs/blog/02-merkle-caching.md)
* [gRPC Leases, Heartbeats, and Worker Preemption](docs/blog/03-grpc-leases-preemption.md)
* [3-5 Minute Demo Video Script & Portfolio Summary](docs/plan/showcase/demo-script.md)

---

## Documentation Index

Comprehensive technical specifications, engineering roadmaps, and developer guides are maintained in the [Documentation Hub](docs/README.md):

* [**System Specifications**](docs/specs/README.md): Architecture, pure DSA graph algorithms, data model, Merkle caching, and ADRs.
* [**Engineering Plans**](docs/plan/README.md): Five-phase implementation roadmap and granular sprint worklogs.
* [**Developer Portal**](docs/development/index.md): Local environment setup, testing, code style, and debugging guides.

For complete reading paths and subsystem index, refer directly to [docs/README.md](docs/README.md).

---

## License

Flowforge is open-source software licensed under the [MIT License](LICENSE).
