#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BENCH_DIR="${ROOT_DIR}/benchmarks/airflow_comparison"
RESULTS_DIR="${BENCH_DIR}/results"
ITERATIONS="${FLOWFORGE_BENCH_ITERATIONS:-20}"
mkdir -p "${RESULTS_DIR}"

echo "==> Building Flowforge Coordinator binary..."
make -C "${ROOT_DIR}" build

echo "==> Running Flowforge benchmark self-test..."
(cd "${ROOT_DIR}/sdk/python" && uv run python "${BENCH_DIR}/flowforge_workflow.py" --self-test)

echo "==> Running Flowforge 50-task distributed & cached benchmark (${ITERATIONS} iterations)..."
FF_JSON="$(cd "${ROOT_DIR}/sdk/python" && uv run python "${BENCH_DIR}/flowforge_workflow.py" --iterations "${ITERATIONS}")"
echo "${FF_JSON}"

OS_INFO="$(uname -srm)"
CPU_MODEL="$(awk -F: '/model name/ {gsub(/^[ \t]+/, "", $2); print $2; exit}' /proc/cpuinfo 2>/dev/null || uname -m)"
CPU_CORES="$(nproc 2>/dev/null || echo "unknown")"
RAM_TOTAL="$(free -h 2>/dev/null | awk '/^Mem:/ {print $2}' || echo "unknown")"
GO_VER="$(go version 2>/dev/null | awk '{print $3}' || echo "unknown")"
PY_VER="$(cd "${ROOT_DIR}/sdk/python" && uv run python --version 2>/dev/null || python3 --version)"

eval "$(python3 - "${FF_JSON}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
cold = d["cold_50_tasks_ms"]
cached = d["cached_50_tasks_ms"]
rss = d["control_plane_rss_mb"]
print(f"COLD_MIN={cold['min']}")
print(f"COLD_P50={cold['p50']}")
print(f"COLD_P95={cold['p95']}")
print(f"COLD_P99={cold['p99']}")
print(f"COLD_MAX={cold['max']}")
print(f"CACHED_MIN={cached['min']}")
print(f"CACHED_P50={cached['p50']}")
print(f"CACHED_P95={cached['p95']}")
print(f"CACHED_P99={cached['p99']}")
print(f"CACHED_MAX={cached['max']}")
print(f"SPEEDUP_P50={d['speedup_p50_x']}")
print(f"RSS_MAX={rss['max']}")
print(f"RSS_FINAL={rss['final']}")
PY
)"

cat > "${RESULTS_DIR}/summary.md" <<EOF
# Benchmark Results: Flowforge 50-Task Sequential DAG

Measured on $(date -u +"%Y-%m-%d %H:%M UTC") across **${ITERATIONS} iterations** (cold + warm cache pairs).

## Environment

| Component | Value |
|---|---|
| **OS / Kernel** | ${OS_INFO} |
| **CPU** | ${CPU_MODEL} (${CPU_CORES} cores) |
| **Memory** | ${RAM_TOTAL} |
| **Go** | ${GO_VER} |
| **Python** | ${PY_VER} |

## Flowforge 50-Task Sequential DAG

| Scenario | Min (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Notes |
|---|---:|---:|---:|---:|---:|---|
| **Cold Run (gRPC dispatch)** | ${COLD_MIN} | ${COLD_P50} | ${COLD_P95} | ${COLD_P99} | ${COLD_MAX} | Cache cleared before each run |
| **Warm Run (100% Merkle Cache Hit)** | ${CACHED_MIN} | ${CACHED_P50} | ${CACHED_P95} | ${CACHED_P99} | ${CACHED_MAX} | Zero worker task executions |

- **p50 Warm-Cache Speedup:** ${SPEEDUP_P50}x
- **Control-Plane RSS Memory (\`flowforge-engine\`):** ${RSS_MAX} MiB max / ${RSS_FINAL} MiB final
- **Airflow Baseline Comparison:** Deferred (see [README.md](../README.md) and [airflow_dag.py](../airflow_dag.py) for the equivalent 50-task DAG).
EOF

echo "==> Benchmark summary written to ${RESULTS_DIR}/summary.md"
