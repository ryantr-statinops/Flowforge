---
name: docker-workflow
description: >-
  Containerized development, multi-stage image builds, E2E integration testing,
  crash-failover simulation, and deployment workflows for Flowforge. Use when
  modifying Dockerfiles, docker-compose.yml, .dockerignore, or running
  containerized tests and local stacks.
---

# Docker & Container Workflow Skill

Use this skill for all container-related tasks: local development stacks, image optimization, E2E testing, failure simulation, and deployment packaging.

## Container Architecture & Image Standards

1. **Go Control Plane (`deployments/docker/Dockerfile.engine`)**:
   - Multi-stage static build (`CGO_ENABLED=0`, `-trimpath`, `-ldflags="-s -w"`) into minimal Alpine/Distroless runtime (< 25MB).
   - Expose `:8080` (REST/Health) and `:9090` (gRPC Worker Stream).
2. **Python Worker (`deployments/docker/Dockerfile.worker`)**:
   - Base: `python:3.12-slim` with `uv` copied from `ghcr.io/astral-sh/uv:latest`.
   - Install dependencies via `uv pip install --no-cache` (never raw `pip`).
   - When building with the `quant` extra (`ta-lib`), install OS-level `libta-lib` headers/libraries in the worker image before `uv pip install`.
3. **Build Context Hygiene (`.dockerignore`)**:
   - Exclude `.git`, `docs/`, `.venv/`, `__pycache__/`, `*.db`, `bin/`, and `pprof/` to keep build contexts fast and clean.

## Local Development & Debugging

Use `Makefile` targets or `docker compose` directly:

```bash
# Build images and start Postgres + Engine + Worker
make docker-build
make docker-up

# Inspect service health and stream logs
docker compose ps
make docker-logs

# Tear down containers and reset database volumes
docker compose down -v
```

## Integration, E2E & Crash-Failover Testing

1. **End-to-End Pipeline Execution**:
   ```bash
   docker compose up -d --build
   docker compose exec worker uv run pytest /app/sdk/python/tests/e2e/
   ```
2. **Lease Timeout & Crash Recovery Simulation (Phase 03)**:
   - Submit a multi-task workflow, then run `docker kill flowforge-worker` mid-execution.
   - Verify via `docker compose logs engine` that the Coordinator expires the 15s lease, transitions the task (`LEASED` -> `RETRYING` -> `READY`), and dispatches to a surviving worker.

## Deployment Checklist

- Keep secrets and DSNs in environment variables (`FLOWFORGE_DB_DSN`), never hardcoded in Dockerfiles or `configs/`.
- Verify health checks pass (`pg_isready` for Postgres, `/health` on `:8080` for Engine) before routing traffic or attaching workers.
