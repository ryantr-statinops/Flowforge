# Phase Execution Workflow

Standard end-to-end procedure for implementing any engineering phase in `docs/plan/phases/`.

## 1. Pre-Flight & Specification Review

1. Read the target phase plan in `docs/plan/phases/0X-*.md` (file tree, task checklist, test matrix, Definition of Done).
2. Read the corresponding system specification in `docs/specs/` (e.g., `03-dsa-and-scheduling.md` for Phase 01, `02-system-architecture.md` for Phase 02-03, `05-caching-and-lineage.md` for Phase 04).
3. Load the matching domain skills from `.agents/skills/`:
   - Go graph & scheduler work: `go-graph-dsa`
   - Python SDK & quant pipelines: `python-sdk-uv`
   - gRPC schema changes: `proto-grpc-sync`
   - Container & E2E stack work: `docker-workflow`
   - Documentation updates: `docs-sync`

## 2. Incremental Implementation

1. Implement one cohesive component or module at a time, matching the exact file paths and package boundaries defined in the phase deliverable tree.
2. Write unit tests and edge-case tests alongside the implementation (covering every row in the phase Test Matrix).
3. Keep functions small, single-purpose, and compliant with `AGENTS.md` and `.agents/rules/security.md`.

## 3. Mandatory Verification Gates

Run all relevant checks before committing:

```bash
# Go Engine checks
go test -race -v ./engine/...
golangci-lint run ./engine/...
go test -benchmem -bench=. ./engine/internal/graph/...   # Verify 100K nodes < 250ms

# Python SDK checks
cd sdk/python
uv run ruff check .
uv run ruff format --check .
uv run mypy --strict src/
uv run pytest tests/
```

For cross-service phases (Phase 03+), also validate the containerized stack:

```bash
make docker-build && make docker-up
docker compose ps
make docker-down
```

## 4. Worklog Sync & Atomic Commits

Follow the `commit-workflow` skill (`.agents/skills/commit-workflow/SKILL.md`) for planning, staging, and remote verification:

1. Update the completed task checkboxes (`- [x]`) in `docs/plan/phases/0X-*.md`.
2. Stage explicit paths, inspect diffs with `git diff --cached --check`, and commit atomically (1 logical file/module per commit) using Conventional Commits (`feat:`, `test:`, `docs:`, `chore:`, `perf:`), without emojis.
3. Push to the confirmed remote branch only after all verification gates pass cleanly, and monitor GitHub Actions CI.
