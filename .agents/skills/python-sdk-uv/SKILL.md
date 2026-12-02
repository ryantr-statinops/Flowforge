---
name: python-sdk-uv
description: >-
  Python SDK and worker development workflow using uv and Rust-backed libraries
  (ruff, pydantic v2, orjson, polars, deltalake). Use when modifying sdk/python/,
  adding Python dependencies, or writing quantitative pipelines.
---

# Python SDK & uv Workflow Skill

Use this skill whenever working on `sdk/python/` or quantitative pipeline examples.

## Core Tooling & Library Standards

1. **Always Use `uv` (Never Raw `pip`)**:
   - Sync development dependencies: `cd sdk/python && uv sync --extra dev`
   - Sync quantitative dependencies: `cd sdk/python && uv sync --extra dev --extra quant`
   - Run all tools via `uv run`: `uv run pytest`, `uv run ruff`, `uv run mypy`.
2. **Prioritize Rust-Backed Libraries**:
   - **JSON & Canonical Hashing**: Use `orjson.dumps(..., option=orjson.OPT_SORT_KEYS)` instead of stdlib `json` for DAG serialization and deterministic Merkle parameter hashing.
   - **Schema Validation**: Use `pydantic` v2 (`pydantic-core`).
   - **Data & Quant Pipelines**: Use `polars`, `pyarrow`, `duckdb`, `deltalake`, `numpy`, `scipy`, `ta-lib`, `vectorbt`, `quantstats` (note: `ta-lib` requires OS-level `libta-lib`).
3. **Strict Typing & Architecture Boundaries**:
   - Python 3.12+ syntax with complete type annotations on all public functions and classes.
   - Keep scheduling and graph traversal logic out of Python; the SDK only compiles DAGs, runs local unit-test runners, or executes tasks leased from the Go Coordinator via gRPC.

## Mandatory Verification Gates

Run all checks from `sdk/python/` before committing:

```bash
cd sdk/python
uv run ruff check .
uv run ruff format --check .
uv run mypy --strict src/
uv run pytest tests/
```
