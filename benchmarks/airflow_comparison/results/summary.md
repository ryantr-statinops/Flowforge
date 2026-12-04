# Benchmark Results: Flowforge 50-Task Sequential DAG

Measured on 2026-12-04 09:39 UTC:

| Scenario | Measured Makespan (ms) | Notes |
|---|---:|---|
| **Flowforge Cold Run (50 sequential tasks over gRPC)** | 84.89 ms | Go Coordinator + Python gRPC Worker |
| **Flowforge Warm Run (100% Merkle Cache Hit)** | 3.43 ms | Zero worker task executions |
