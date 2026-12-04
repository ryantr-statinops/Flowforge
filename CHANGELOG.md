# Changelog

All notable changes to Flowforge OSS are documented in this file.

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
