# Benchmark Results: Flowforge 50-Task Sequential DAG

Measured on 2026-12-29 16:46 UTC across **20 iterations** (cold + warm cache pairs).

## Environment

| Component | Value |
|---|---|
| **OS / Kernel** | Linux 7.2.15-76070215-generic x86_64 |
| **CPU** | Intel(R) Core(TM) i9-9880H CPU @ 2.30GHz (16 cores) |
| **Memory** | 31Gi |
| **Go** | go1.26.7 |
| **Python** | Python 3.13.15 |

## Flowforge 50-Task Sequential DAG

| Scenario | Min (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Notes |
|---|---:|---:|---:|---:|---:|---|
| **Cold Run (gRPC dispatch)** | 67.64 | 74.11 | 90.46 | 234.83 | 234.83 | Cache cleared before each run |
| **Warm Run (100% Merkle Cache Hit)** | 48.81 | 57.35 | 63.85 | 66.27 | 66.27 | Zero worker task executions |

- **p50 Warm-Cache Speedup:** 1.29x
- **Control-Plane RSS Memory (`flowforge-engine`):** 22.08 MiB max / 22.08 MiB final
- **Airflow Baseline Comparison:** Deferred (see [README.md](../README.md) and [airflow_dag.py](../airflow_dag.py) for the equivalent 50-task DAG).
