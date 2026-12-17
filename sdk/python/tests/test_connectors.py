"""Unit tests for DuckDB, Postgres, and ClickHouse IO connectors."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from flowforge.io import (
    read_clickhouse,
    read_delta_artifact,
    read_duckdb,
    read_postgres,
    write_delta_artifact,
    write_duckdb,
)


class _FakeRel:
    def __init__(self, rows: list[tuple[Any, ...]], cols: list[str]) -> None:
        self._rows = rows
        self.description = [(c,) for c in cols]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _FakeDuckConn:
    def __init__(self) -> None:
        self.executed: list[str] = []
        self.registered: dict[str, Any] = {}

    def execute(self, query: str, params: list[Any] | None = None) -> _FakeRel:
        self.executed.append(query)
        return _FakeRel([(1, "BTC-USDT", 102.5)], ["id", "symbol", "price"])

    def register(self, name: str, df: Any) -> None:
        self.registered[name] = df

    def close(self) -> None:
        pass


class _FakeCursor:
    description = [("symbol",), ("qty",)]

    def execute(self, query: str) -> None:
        self.last_query = query

    def fetchall(self) -> list[tuple[Any, ...]]:
        return [("ETH-USDT", 5.0)]


class _FakePgConn:
    def cursor(self) -> _FakeCursor:
        return _FakeCursor()


class _FakeCHResult:
    column_names = ("symbol", "px")
    result_rows = [("SOL-USDT", 210.0)]


class _FakeCHClient:
    def query(self, query: str) -> _FakeCHResult:
        return _FakeCHResult()


def test_connectors_with_mock_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_polars = type(
        "_FakePL",
        (),
        {
            "DataFrame": staticmethod(
                lambda rows, schema, orient="row": {"rows": rows, "schema": schema}
            )
        },
    )
    monkeypatch.setattr("flowforge.io.database._import_polars", lambda: fake_polars)

    duck = _FakeDuckConn()
    res_duck = read_duckdb("SELECT 1", connection=duck)
    assert res_duck["schema"] == ["id", "symbol", "price"]

    rows_written = write_duckdb([{"a": 1}, {"a": 2}], "ticks", connection=duck, mode="append")
    assert rows_written == 2
    assert any("INSERT INTO ticks" in q for q in duck.executed)

    res_pg = read_postgres(
        "SELECT symbol, qty FROM trades", "postgresql://...", connection=_FakePgConn()
    )
    assert res_pg["rows"] == [("ETH-USDT", 5.0)]

    res_ch = read_clickhouse("SELECT symbol, px FROM quotes", client=_FakeCHClient())
    assert res_ch["rows"] == [("SOL-USDT", 210.0)]


def test_write_duckdb_invalid_mode() -> None:
    with pytest.raises(ValueError, match="Unsupported write mode"):
        write_duckdb([], "ticks", mode="overwrite", connection=_FakeDuckConn())


def test_delta_artifact_round_trip(tmp_path: Path) -> None:
    pytest.importorskip("deltalake")
    pa = pytest.importorskip("pyarrow")
    table = pa.table({"ticker": ["BTC"], "close": [42_000.0]})
    path = write_delta_artifact(table, tmp_path / "delta")
    restored = read_delta_artifact(path, backend="pyarrow")
    assert restored.num_rows == 1
    assert restored.column("close").to_pylist() == [42_000.0]
