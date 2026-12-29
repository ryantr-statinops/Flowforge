# Flowforge vs Apache Airflow Benchmarks

This directory contains a 50-task sequential micro-latency benchmark comparing Flowforge's reactive Go Coordinator against an equivalent Apache Airflow DAG ([airflow_dag.py](airflow_dag.py)).

## Methodology

Each iteration runs two 50-task sequential workflows (`micro_step` with zero artificial sleep) against an isolated `flowforge-engine` + `FlowforgeWorker` pair over local gRPC and HTTP:

1. **Cold Run:** Calls `POST /v1/cache/clear` before submitting, forcing all 50 sequential tasks to dispatch and execute on the worker.
2. **Warm Cache Run:** Re-submits the identical 50-task spec immediately after, exercising 100% Merkle cache hits with zero worker task executions.
3. **Memory Sampling:** Reads `VmRSS` from `/proc/<pid>/status` for the `flowforge-engine` process after each iteration.

Timings are summarized across `N` iterations (default `20`) using nearest-rank `min`, `p50`, `p95`, `p99`, and `max`.

## Reproducing the Flowforge Benchmark

```bash
./benchmarks/airflow_comparison/run_benchmarks.sh
# Optional: override iteration count
FLOWFORGE_BENCH_ITERATIONS=30 ./benchmarks/airflow_comparison/run_benchmarks.sh
```

The script builds `bin/flowforge-engine`, runs the percentile self-test, executes the benchmark pairs, records host environment metadata (OS, CPU, RAM, Go, Python), and writes the report to [results/summary.md](results/summary.md).

## Airflow Baseline Status

[airflow_dag.py](airflow_dag.py) defines the equivalent 50-task sequential DAG for Apache Airflow. Live side-by-side execution of the Airflow container baseline on the same host is deferred to a follow-up run.
