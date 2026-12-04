#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BENCH_DIR="${ROOT_DIR}/benchmarks/airflow_comparison"
RESULTS_DIR="${BENCH_DIR}/results"
mkdir -p "${RESULTS_DIR}"

echo "==> Building Flowforge Coordinator binary..."
make -C "${ROOT_DIR}" build

echo "==> Running Flowforge 50-task distributed & cached benchmark..."
FF_JSON="$(cd "${ROOT_DIR}/sdk/python" && uv run python "${BENCH_DIR}/flowforge_workflow.py")"
echo "${FF_JSON}"

COLD_MS="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["cold_50_tasks_ms"])' "${FF_JSON}")"
CACHED_MS="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["cached_50_tasks_ms"])' "${FF_JSON}")"

cat > "${RESULTS_DIR}/summary.md" <<EOF
# Benchmark Results: Flowforge 50-Task Sequential DAG

Measured on $(date -u +"%Y-%m-%d %H:%M UTC"):

| Scenario | Measured Makespan (ms) | Notes |
|---|---:|---|
| **Flowforge Cold Run (50 sequential tasks over gRPC)** | ${COLD_MS} ms | Go Coordinator + Python gRPC Worker |
| **Flowforge Warm Run (100% Merkle Cache Hit)** | ${CACHED_MS} ms | Zero worker task executions |
EOF

echo "==> Benchmark summary written to ${RESULTS_DIR}/summary.md"
