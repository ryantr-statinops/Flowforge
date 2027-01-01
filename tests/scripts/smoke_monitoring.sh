#!/usr/bin/env bash
# Smoke-test the optional monitoring overlay: engine /metrics -> Prometheus -> Grafana.
# Usage:
#   FLOWFORGE_AUTH_TOKEN=smoke ./tests/scripts/smoke_monitoring.sh
#   KEEP_UP=1 ./tests/scripts/smoke_monitoring.sh   # leave the stack running afterwards
set -euo pipefail

cd "$(dirname "$0")/../.."
export FLOWFORGE_AUTH_TOKEN="${FLOWFORGE_AUTH_TOKEN:-smoke-token}"
COMPOSE="docker compose -f docker-compose.yml -f docker-compose.monitoring.yml"

cleanup() {
  if [ "${KEEP_UP:-0}" != "1" ]; then
    $COMPOSE down >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

echo "==> Starting engine, Prometheus and Grafana..."
$COMPOSE up -d --build engine prometheus grafana

wait_for() {
  local name="$1"
  local url="$2"
  local pattern="$3"
  for _ in $(seq 1 60); do
    if curl -fsS "$url" 2>/dev/null | grep -q "$pattern"; then
      echo "    $name OK"
      return 0
    fi
    sleep 2
  done
  echo "ERROR: $name did not become ready: $url" >&2
  $COMPOSE logs --tail=50 engine prometheus grafana >&2 || true
  return 1
}

echo "==> Checking engine metrics endpoint..."
wait_for "engine /metrics" "http://localhost:8080/metrics" "flowforge_workflows_submitted_total"

echo "==> Checking Prometheus readiness and scrape result..."
wait_for "prometheus ready" "http://localhost:9091/-/ready" "Ready"
for _ in $(seq 1 30); do
  if curl -fsS "http://localhost:9091/api/v1/query?query=flowforge_workers_connected" 2>/dev/null \
    | grep -q "flowforge_workers_connected"; then
    echo "    prometheus query OK"
    break
  fi
  sleep 2
  if [ "$_" = "30" ]; then
    echo "ERROR: Prometheus did not scrape flowforge_workers_connected" >&2
    exit 1
  fi
done

echo "==> Checking Grafana health..."
wait_for "grafana health" "http://localhost:3000/api/health" '"database": "ok"'

echo "Monitoring smoke test passed."
echo "Grafana: http://localhost:3000 (dashboard: Flowforge / Flowforge Coordinator)"
