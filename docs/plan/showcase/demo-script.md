# 3-5 Minute Demo Video Script and Portfolio Summary

This guide provides a repeatable script for recording the P5 walkthrough video and a concise set of verified metrics for CV/LinkedIn profiles.

## Demo Video Script (3-5 Minutes)

### 0:00 - 0:45 | Problem & Architecture
- Show the top of `README.md` (`docs/assets/scheduling-latency-comparison.svg` and `docs/assets/architecture-dark.svg`).
- Explain the two bottlenecks Flowforge targets: poll-driven scheduling latency (2-10s/task) and multi-container control-plane memory overhead.

### 0:45 - 2:15 | Five-Minute Local Demo (`make demo`)
Run:
```bash
make demo
```
Highlight on screen:
1. Cold run of the BTC-USD quant pipeline (ingest, clean, features, backtest, quality gate).
2. Warm run hitting the Merkle cache with zero task re-execution.
3. Three-partition backfill and a failing `@quality_gate` catching bad data.
4. Lineage tree output.

### 2:15 - 3:30 | Distributed Benchmarks & Reliability
Run:
```bash
./benchmarks/airflow_comparison/run_benchmarks.sh
```
Show:
- `benchmarks/airflow_comparison/results/summary.md` (`74.11 ms p50` cold, `57.35 ms p50` warm cache across 20 iterations, `22.08 MiB` RSS).
- Briefly show `/metrics` Prometheus exposition and `docker-compose.monitoring.yml` Grafana dashboard (`docs/assets/grafana-dashboard.json`).

### 3:30 - 4:30 | Closing & Trade-Offs
- Summarize what is built (Go graph core, gRPC leases, Merkle cache, WAL/Postgres recovery, 85%+ coverage gates) and honest trade-offs (single active coordinator, JSON-over-gRPC codec).

## Verified Metrics for CV / LinkedIn

- Built **Flowforge**, a Go + Python distributed DAG orchestrator with a **12 MB** static control-plane binary using **22.08 MiB RSS** at runtime.
- Engineered an in-memory Go DAG scheduler (Kahn's sort + critical-path max-heap) achieving **4.39 ms/op** on 100K nodes, **0 B/op** heap allocations in ready-heap ops, and **0.112 ms/op** reactive dispatch on a 50-task DAG.
- Implemented content-addressed Merkle caching, gRPC worker lease failover (15s TTL + `SIGTERM` preemption), WAL/PostgreSQL crash recovery, and Prometheus/trace-ID observability with **94.7%** Python test coverage and **85%+** Go package gates.
