"""Columnar artifact helpers for Polars, PyArrow, and DuckDB."""

from __future__ import annotations

import hashlib
import importlib
from pathlib import Path
from typing import Any

from flowforge.exceptions import FlowforgeError


def sha256_file(path: Path) -> str:
    """Compute the streaming SHA-256 checksum of a file."""
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _require_optional(module_name: str) -> Any:
    try:
        return importlib.import_module(module_name)
    except ImportError as exc:
        raise FlowforgeError(
            f"Optional dependency '{module_name}' is required. Install with: uv sync --extra quant"
        ) from exc


def write_parquet_artifact(data: Any, path: Path) -> tuple[Path, str]:
    """Write a Polars DataFrame/LazyFrame or PyArrow Table to Parquet and return (path, sha256)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if hasattr(data, "collect"):
        data = data.collect()

    if hasattr(data, "write_parquet"):
        data.write_parquet(path)
    else:
        pq = _require_optional("pyarrow.parquet")
        pq.write_table(data, path)

    return path, sha256_file(path)


def read_delta_artifact(path: Path, *, backend: str = "pyarrow") -> Any:
    """Read a Delta Lake table using PyArrow or Polars."""
    delta = _require_optional("deltalake")
    arrow_table = delta.DeltaTable(str(path)).to_pyarrow_table()
    if backend == "pyarrow":
        return arrow_table
    if backend == "polars":
        pl = _require_optional("polars")
        return pl.from_arrow(arrow_table)
    raise FlowforgeError(f"Unsupported Delta backend: {backend}")


def write_delta_artifact(data: Any, path: Path, *, mode: str = "overwrite") -> Path:
    """Write a Polars DataFrame/LazyFrame or PyArrow Table to a Delta Lake table."""
    delta = _require_optional("deltalake")
    path.parent.mkdir(parents=True, exist_ok=True)
    if hasattr(data, "collect"):
        data = data.collect()
    delta.write_deltalake(str(path), data, mode=mode)
    return path


def read_parquet_artifact(path: Path, *, backend: str = "polars") -> Any:
    """Read a Parquet artifact using Polars, PyArrow, or DuckDB."""
    if backend == "polars":
        pl = _require_optional("polars")
        return pl.read_parquet(path)
    if backend == "pyarrow":
        pq = _require_optional("pyarrow.parquet")
        return pq.read_table(path)
    if backend == "duckdb":
        duckdb = _require_optional("duckdb")
        return duckdb.read_parquet(str(path))
    raise FlowforgeError(f"Unsupported columnar backend: {backend}")
