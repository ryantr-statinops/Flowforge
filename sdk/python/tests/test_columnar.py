"""Unit tests for columnar artifact helpers (Parquet / Delta / DuckDB backends)."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import pytest

from flowforge.exceptions import FlowforgeError
from flowforge.io.columnar import (
    _require_optional,
    read_delta_artifact,
    read_parquet_artifact,
    sha256_file,
    write_delta_artifact,
    write_parquet_artifact,
)


def test_sha256_file_matches_hashlib(tmp_path: Path) -> None:
    target = tmp_path / "payload.bin"
    payload = b"flowforge-columnar" * 4096  # spans multiple read chunks
    target.write_bytes(payload)
    assert sha256_file(target) == hashlib.sha256(payload).hexdigest()


def test_require_optional_missing_module_raises() -> None:
    with pytest.raises(FlowforgeError, match="Optional dependency"):
        _require_optional("flowforge_definitely_missing_module_xyz")


def test_require_optional_returns_installed_module() -> None:
    pytest.importorskip("polars")
    module = _require_optional("polars")
    assert module.__name__ == "polars"


def test_write_and_read_parquet_polars(tmp_path: Path) -> None:
    pl = pytest.importorskip("polars")
    df = pl.DataFrame({"ticker": ["BTC", "ETH"], "close": [42000.0, 3000.0]})
    path = tmp_path / "nested" / "prices.parquet"
    written, digest = write_parquet_artifact(df, path)
    assert written == path
    assert digest == sha256_file(path)

    restored = read_parquet_artifact(path, backend="polars")
    assert restored.height == 2
    assert restored["ticker"].to_list() == ["BTC", "ETH"]


def test_write_parquet_lazy_frame_collects(tmp_path: Path) -> None:
    pl = pytest.importorskip("polars")
    lazy = pl.DataFrame({"x": [1, 2, 3]}).lazy()
    path = tmp_path / "lazy.parquet"
    write_parquet_artifact(lazy, path)
    restored = read_parquet_artifact(path, backend="polars")
    assert restored["x"].to_list() == [1, 2, 3]


def test_write_and_read_parquet_pyarrow(tmp_path: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    table = pa.table({"ticker": ["BTC"], "close": [42000.0]})
    path = tmp_path / "arrow.parquet"
    write_parquet_artifact(table, path)

    restored = read_parquet_artifact(path, backend="pyarrow")
    assert restored.num_rows == 1
    assert restored.column("ticker").to_pylist() == ["BTC"]


def test_read_parquet_duckdb_backend(tmp_path: Path) -> None:
    pl = pytest.importorskip("polars")
    pytest.importorskip("duckdb")
    path = tmp_path / "duck.parquet"
    write_parquet_artifact(pl.DataFrame({"x": [10, 20]}), path)

    relation = read_parquet_artifact(path, backend="duckdb")
    rows = relation.fetchall()
    assert rows == [(10,), (20,)]


def test_read_parquet_unsupported_backend(tmp_path: Path) -> None:
    target = tmp_path / "any.parquet"
    target.write_bytes(b"not-a-parquet-file")
    with pytest.raises(FlowforgeError, match="Unsupported columnar backend"):
        read_parquet_artifact(target, backend="bogus")


def test_delta_round_trip_polars_backend(tmp_path: Path) -> None:
    pytest.importorskip("polars")
    pa = pytest.importorskip("pyarrow")
    pytest.importorskip("deltalake")
    table = pa.table({"ticker": ["BTC", "ETH"], "close": [42000.0, 3000.0]})
    path = write_delta_artifact(table, tmp_path / "delta_table")

    restored: Any = read_delta_artifact(path, backend="polars")
    assert restored.height == 2
    assert restored["ticker"].to_list() == ["BTC", "ETH"]


def test_delta_unsupported_backend(tmp_path: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    pytest.importorskip("deltalake")
    path = write_delta_artifact(pa.table({"x": [1]}), tmp_path / "delta_bad_backend")
    with pytest.raises(FlowforgeError, match="Unsupported Delta backend"):
        read_delta_artifact(path, backend="bogus")
