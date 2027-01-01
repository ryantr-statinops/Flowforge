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


def _fail_import(monkeypatch: pytest.MonkeyPatch, module_name: str) -> None:
    import importlib

    real_import = importlib.import_module

    def fake_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == module_name:
            raise ModuleNotFoundError(f"No module named '{module_name}'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(importlib, "import_module", fake_import)


def test_import_polars_missing_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _fail_import(monkeypatch, "polars")
    with pytest.raises(ImportError, match="polars"):
        read_duckdb("SELECT 1")


def test_read_duckdb_missing_duckdb_module(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("polars")
    _fail_import(monkeypatch, "duckdb")
    with pytest.raises(ImportError, match="duckdb"):
        read_duckdb("SELECT 1")


def test_read_duckdb_real_connection_and_params() -> None:
    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("polars")
    conn = duckdb.connect(database=":memory:")
    try:
        conn.execute(
            "CREATE TABLE ticks AS SELECT 1 AS id, 'BTC' AS symbol UNION ALL SELECT 2, 'ETH'"
        )
        df = read_duckdb("SELECT symbol FROM ticks WHERE id > ?", params=[1], connection=conn)
        assert df["symbol"].to_list() == ["ETH"]

        owned = read_duckdb("SELECT 42 AS answer", database=":memory:")
        assert owned["answer"].to_list() == [42]
    finally:
        conn.close()


class _FakeArrowRel:
    description = [("symbol",)]

    def fetch_arrow_table(self) -> Any:
        pa = pytest.importorskip("pyarrow")
        return pa.table({"symbol": ["SOL"]})


class _FakeArrowConn:
    def execute(self, query: str, params: list[Any] | None = None) -> _FakeArrowRel:
        return _FakeArrowRel()


class _FakePlainRel:
    description = [("symbol",), ("qty",)]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return [("ADA", 7)]


class _FakePlainConn:
    def execute(self, query: str, params: list[Any] | None = None) -> _FakePlainRel:
        return _FakePlainRel()


def test_read_duckdb_arrow_and_plain_fallbacks() -> None:
    pytest.importorskip("polars")
    pytest.importorskip("pyarrow")
    arrow_df = read_duckdb("SELECT 1", connection=_FakeArrowConn())
    assert arrow_df["symbol"].to_list() == ["SOL"]

    plain_df = read_duckdb("SELECT 1", connection=_FakePlainConn())
    assert plain_df["qty"].to_list() == [7]


def test_write_duckdb_replace_and_append_real() -> None:
    duckdb = pytest.importorskip("duckdb")
    pa = pytest.importorskip("pyarrow")
    pytest.importorskip("polars")
    conn = duckdb.connect(database=":memory:")
    try:
        first = pa.table({"symbol": ["BTC", "ETH"]})
        assert write_duckdb(first, "ticks", connection=conn, mode="replace") == 2
        second = pa.table({"symbol": ["SOL"]})
        assert write_duckdb(second, "ticks", connection=conn, mode="append") == 1

        df = read_duckdb("SELECT symbol FROM ticks ORDER BY symbol", connection=conn)
        assert df["symbol"].to_list() == ["BTC", "ETH", "SOL"]
    finally:
        conn.close()


def test_write_duckdb_missing_module(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("polars")
    _fail_import(monkeypatch, "duckdb")
    with pytest.raises(ImportError, match="duckdb"):
        write_duckdb([], "ticks")


class _FakeEmptyCursor:
    description = None

    def execute(self, query: str) -> None:
        self.last_query = query

    def fetchall(self) -> list[tuple[Any, ...]]:
        return []


class _FakeEmptyPgConn:
    def cursor(self) -> _FakeEmptyCursor:
        return _FakeEmptyCursor()


def test_read_postgres_empty_result_columns() -> None:
    pytest.importorskip("polars")
    df = read_postgres("SELECT nothing", "postgresql://unused", connection=_FakeEmptyPgConn())
    assert df.height == 0


def test_read_postgres_missing_psycopg(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("polars")
    _fail_import(monkeypatch, "psycopg")
    with pytest.raises(ImportError, match="psycopg"):
        read_postgres("SELECT 1", "postgresql://unused")


def test_read_clickhouse_missing_module(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("polars")
    _fail_import(monkeypatch, "clickhouse_connect")
    with pytest.raises(ImportError, match="clickhouse-connect"):
        read_clickhouse("SELECT 1")


def test_delta_artifact_round_trip(tmp_path: Path) -> None:
    pytest.importorskip("deltalake")
    pa = pytest.importorskip("pyarrow")
    table = pa.table({"ticker": ["BTC"], "close": [42_000.0]})
    path = write_delta_artifact(table, tmp_path / "delta")
    restored = read_delta_artifact(path, backend="pyarrow")
    assert restored.num_rows == 1
    assert restored.column("close").to_pylist() == [42_000.0]
