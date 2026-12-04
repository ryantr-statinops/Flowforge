# Flowforge vs Apache Airflow Benchmarks

This directory contains a 50-task sequential micro-latency benchmark comparing Flowforge's reactive Go Coordinator against an equivalent Apache Airflow DAG ([airflow_dag.py](airflow_dag.py)).

## Reproducing the Flowforge Benchmark

```bash
./benchmarks/airflow_comparison/run_benchmarks.sh
```

The script builds `bin/flowforge-engine`, starts an isolated Go Coordinator + Python gRPC Worker, executes a 50-task sequential DAG (cold run + warm Merkle-cached rerun), and writes measured timings to `results/summary.md`.
