# Observability: Metrics, Prometheus, and Grafana

Flowforge exposes Prometheus-compatible metrics at `GET /metrics` on the
Coordinator HTTP port. Metrics are rendered by the Go engine with no external
Prometheus client dependency.

## Metrics Reference

| Metric | Type | Description |
|---|---|---|
| `flowforge_workflows_submitted_total` | counter | Workflows accepted via `POST /v1/workflows` |
| `flowforge_workflows_cancelled_total` | counter | Workflows cancelled by clients |
| `flowforge_workers_connected` | gauge | Currently registered workers |
| `flowforge_tasks_dispatched_total` | counter | Tasks leased to workers |
| `flowforge_tasks_completed_total` | counter | Tasks completed successfully |
| `flowforge_tasks_failed_total` | counter | Tasks that failed terminally |
| `flowforge_tasks_retried_total` | counter | Task retries scheduled after failure |
| `flowforge_tasks_cached_total` | counter | Tasks served from the Merkle cache |
| `flowforge_leases_expired_total` | counter | Leases reaped after expiry or timeout |
| `flowforge_cache_hits_total` | counter | Merkle cache hits |
| `flowforge_cache_misses_total` | counter | Merkle cache misses |
| `flowforge_active_leases` | gauge | Leases currently held by workers |
| `flowforge_active_workflows` | gauge | Workflow runs not yet in a terminal state |

Cardinality boundary: metrics intentionally carry **no labels**. In
particular, workflow IDs, task IDs, worker IDs, and partition keys are never
used as label values, so series count stays constant regardless of workload.

## Enable the Monitoring Stack (Optional Overlay)

Prometheus and Grafana are not part of the default stack. They run through an
additional Compose overlay:

```bash
export FLOWFORGE_AUTH_TOKEN=change-me
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml up -d --build
```

Services:

| Service | URL | Notes |
|---|---|---|
| Prometheus | http://localhost:9091 | Scrapes `engine:8080/metrics` every 15s (`monitoring/prometheus.yml`) |
| Grafana | http://localhost:3000 | Default local credentials `admin` / `admin`; override with `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` |

Grafana is provisioned automatically: the Prometheus datasource comes from
`monitoring/grafana/provisioning/datasources/prometheus.yml` and the sample
dashboard (`docs/assets/grafana-dashboard.json`, folder "Flowforge") from
`monitoring/grafana/provisioning/dashboards/dashboards.yml`.

Stop the overlay with:

```bash
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml down
```

## Smoke Test

`tests/scripts/smoke_monitoring.sh` starts the stack, verifies `/metrics` is
served, checks Prometheus scraped `flowforge_workers_connected`, confirms
Grafana health, and tears the stack down (set `KEEP_UP=1` to leave it
running):

```bash
FLOWFORGE_AUTH_TOKEN=smoke ./tests/scripts/smoke_monitoring.sh
```

## Dashboard Panels

The sample dashboard covers: workers connected, workflow submission rate,
tasks dispatched/completed/failed/cached/retried, active leases and
workflows, lease expiries, workflows cancelled, and cache hits/misses plus
hit ratio.
