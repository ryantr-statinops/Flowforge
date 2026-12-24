# Debugging, Profiling & Diagnostics Guide

This guide provides practical troubleshooting techniques and diagnostics for engineers developing Flowforge.

---

## 1. Coordinator Runtime Configuration

Configure the coordinator through environment variables:

* `FLOWFORGE_LOG_LEVEL` is not currently read by the coordinator; the default structured JSON logger runs at `INFO`.
* `FLOWFORGE_AUTH_TOKEN`: shared bearer token for HTTP and gRPC.
* `FLOWFORGE_ALLOW_UNAUTHENTICATED_LOCAL`: set to `1` only for trusted local development.
* `FLOWFORGE_DB_DRIVER`: `postgres` or `postgresql` for PostgreSQL; any other value uses the standalone file WAL.
* `FLOWFORGE_DB_DSN`: PostgreSQL connection string.
* `FLOWFORGE_ARTIFACT_DIR`: directory for the standalone WAL file.
* `FLOWFORGE_HTTP_ADDR`, `FLOWFORGE_GRPC_ADDR`: listen addresses.
* `FLOWFORGE_LEASE_TTL_MS`, `FLOWFORGE_HEARTBEAT_MS`: lease and heartbeat timing.
* `FLOWFORGE_HTTP_READ_TIMEOUT_MS`, `FLOWFORGE_HTTP_WRITE_TIMEOUT_MS`, `FLOWFORGE_HTTP_IDLE_TIMEOUT_MS`: HTTP server timeouts.

---

## 2. Common Local Startup Checks

```bash
# Go toolchain
go version
gofmt -s -l .
cd engine && go test -race ./...

# Python SDK
cd sdk/python
uv sync --extra dev
uv run ruff check .
uv run ruff format --check .
uv run mypy src/flowforge
```

---

## 3. Inspecting Coordinator State

Standalone mode stores state in `flowforge.wal.jsonl` under `FLOWFORGE_ARTIFACT_DIR`. PostgreSQL mode stores state in the `workflows` and `task_checkpoints` tables.

Useful checks:

```bash
# View HTTP health
curl http://localhost:8080/healthz

# Fetch workflow status
curl -H "Authorization: Bearer $FLOWFORGE_AUTH_TOKEN" \
  http://localhost:8080/v1/workflows/<workflow_id>

# Fetch captured task logs
curl -H "Authorization: Bearer $FLOWFORGE_AUTH_TOKEN" \
  http://localhost:8080/v1/workflows/<workflow_id>/logs
```

---

## 4. Debugging Python Workers

The worker reads `FLOWFORGE_AUTH_TOKEN` when no token is passed. To run a worker:

```bash
python -m flowforge.worker.agent --coordinator localhost:9090
```

Or use the CLI:

```bash
flowforge worker --coordinator localhost:9090
```

---

## 5. Inspecting Workflow Lineage and Replay

```bash
flowforge status <workflow_id>
flowforge lineage <workflow_id>
flowforge logs <workflow_id>
flowforge replay <workflow_id> --inspect
```
