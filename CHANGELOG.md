# Changelog

All notable changes to Flowforge OSS are documented in this file.

## [Unreleased]

### Added
- **Operational reliability (P3)**:
  - Full Prometheus exposition at `/metrics`: task lifecycle counters (dispatched, completed, failed, retried, cached), expired-lease counter, Merkle cache hit/miss counters, and active lease/workflow gauges. Metrics carry no labels, so series count stays constant.
  - Optional monitoring overlay (`docker-compose.monitoring.yml`): Prometheus scraping the engine every 15s and a provisioned Grafana dashboard (`docs/assets/grafana-dashboard.json`) covering throughput, task outcomes, workers/leases, cache, retries, and expiries. Verified by `scripts/smoke_monitoring.sh`.
  - End-to-end trace IDs: a valid caller-provided `X-Trace-Id` (HTTP) / `x-trace-id` (gRPC metadata) is propagated, otherwise the engine generates a UUIDv4. The ID flows through workflow submission, task assignments, worker completions, and streamed log chunks, and is returned in HTTP responses.
- **Chaos & recovery drills**: scripted failure scenarios covering worker process kill mid-task, lease expiry retry, late reports after terminal expiry, coordinator restart from WAL (pending and running tasks) and PostgreSQL, terminal-workflow recovery semantics, and cancellation of running tasks.
- **Coverage gates**: Go per-package gates (`api`, `storage`, `scheduler`, `cache` >= 85% statements, via `scripts/check_go_coverage.sh`) and Python hybrid gates (total >= 85% plus per-module floors, via `scripts/check_python_coverage.py`), both enforced in CI and through `make coverage`.

### Fixed
- Recovery now reloads terminal workflows as queryable, non-active snapshots instead of dropping them, so a completed workflow still reports `COMPLETED` after a coordinator restart and is never redispatched.

## [0.1.0] - 2026-12-04

### Added
- **Go Control Plane (`engine/`)**:
  - CSR/adjacency graph core with Kahn's topological sort, 3-color DFS cycle detection, Critical-Path-First scheduling, and zero-allocation ready heap (`100K` nodes validated in `4.39 ms/op`).
  - Reactive event-driven scheduler (`0.112 ms/op` for 50-task DAG) with worker lease registry and heartbeat expiration.
  - HTTP REST API (`/healthz`, `/metrics`, `/v1/workflows`, `/v1/workflows/{id}/lineage`, `/v1/workflows/{id}/logs`, `/v1/cache/stats`, `/v1/cache/clear`) and gRPC `ExecutionService` (`RegisterWorker`, `EstablishSession`, `StreamTaskLogs`).
  - Pluggable persistence: zero-CGo `FileWALStore` crash recovery and pure-Go `PostgresRepository` (`pgx/v5`).
  - Content-addressed `MerkleCache` with AST + parameter + upstream hash deduplication.
- **Python Worker & SDK (`sdk/python/`)**:
  - `@task`, `@workflow`, and `@quality_gate` decorators with AST normalization and deterministic Merkle hashing.
  - `Partition` model for `business_date` / `ticker` financial slicing.
  - In-process `LocalRunner` and distributed gRPC `FlowforgeWorker` with stdout/stderr log streaming.
  - CLI (`flowforge run`, `submit`, `backfill`, `status`, `lineage`, `logs`, `cancel`, `cache`, `worker`).
  - Storage & IO connectors: `LocalArtifactStore`, `S3ArtifactStore`, Parquet helpers, `read_duckdb`, `write_duckdb`, `read_postgres`, `read_clickhouse`.
- **Examples, Docker, & Release**:
  - `examples/quant_backtest/pipeline.py` and `examples/finance_etl/pipeline.py`.
  - Multi-stage Dockerfiles (`alpine:3.20` engine + `python:3.12-slim` worker) and `docker-compose.yml`.
  - Automated distributed Go+Python E2E integration tests, CI workflow, and GoReleaser configuration.
