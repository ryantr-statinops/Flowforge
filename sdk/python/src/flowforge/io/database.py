"""Lazy-imported database IO connectors (DuckDB, PostgreSQL, ClickHouse) returning Polars DataFrames."""

from __future__ import annotations

import importlib
from collections.abc import Sequence
from typing import Any


def _import_polars() -> Any:
    try:
        return importlib.import_module("polars")
    except ModuleNotFoundError as exc:
        raise ImportError(
            "Database connectors require 'polars' (install flowforge-sdk[quant])"
        ) from exc


def read_duckdb(
    query: str,
    *,
    database: str = ":memory:",
    params: Sequence[Any] | None = None,
    connection: Any | None = None,
) -> Any:
    """Execute a DuckDB SQL query and return results as a Polars DataFrame."""
    pl = _import_polars()
    owns_conn = connection is None
    if connection is None:
        try:
            duckdb = importlib.import_module("duckdb")
        except ModuleNotFoundError as exc:
            raise ImportError("read_duckdb requires 'duckdb' to be installed") from exc
        connection = duckdb.connect(database=database)

    try:
        rel = connection.execute(query, list(params) if params is not None else [])
        if hasattr(rel, "pl"):
            return rel.pl()
        if hasattr(rel, "fetch_arrow_table"):
            return pl.from_arrow(rel.fetch_arrow_table())
        cols = [desc[0] for desc in (rel.description or [])]
        rows = rel.fetchall()
        return pl.DataFrame(rows, schema=cols, orient="row")
    finally:
        if owns_conn:
            connection.close()


def write_duckdb(
    df: Any,
    table_name: str,
    *,
    database: str = ":memory:",
    mode: str = "replace",
    connection: Any | None = None,
) -> int:
    """Write a Polars DataFrame to a DuckDB table and return row count."""
    if mode not in {"replace", "append"}:
        raise ValueError(f"Unsupported write mode '{mode}', expected 'replace' or 'append'")

    owns_conn = connection is None
    if connection is None:
        try:
            duckdb = importlib.import_module("duckdb")
        except ModuleNotFoundError as exc:
            raise ImportError("write_duckdb requires 'duckdb' to be installed") from exc
        connection = duckdb.connect(database=database)

    try:
        connection.register("_ff_stage_df", df)
        if mode == "replace":
            connection.execute(
                f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM _ff_stage_df"
            )
        else:
            connection.execute(
                f"CREATE TABLE IF NOT EXISTS {table_name} AS SELECT * FROM _ff_stage_df WHERE 1=0"
            )
            connection.execute(f"INSERT INTO {table_name} SELECT * FROM _ff_stage_df")
        return int(len(df))
    finally:
        if owns_conn:
            connection.close()


def read_postgres(
    query: str,
    dsn: str,
    *,
    connection: Any | None = None,
) -> Any:
    """Execute a PostgreSQL query and return results as a Polars DataFrame."""
    pl = _import_polars()
    if connection is not None:
        cur = connection.cursor()
        cur.execute(query)
        cols = [desc[0] for desc in (cur.description or [])]
        rows = cur.fetchall()
        return pl.DataFrame(rows, schema=cols, orient="row")

    try:
        psycopg = importlib.import_module("psycopg")
    except ModuleNotFoundError as exc:
        raise ImportError(
            "read_postgres requires 'psycopg' or 'connectorx' to be installed"
        ) from exc

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            cols = [desc[0] for desc in (cur.description or [])]
            rows = cur.fetchall()
            return pl.DataFrame(rows, schema=cols, orient="row")


def read_clickhouse(
    query: str,
    *,
    host: str = "localhost",
    port: int = 8123,
    database: str = "default",
    client: Any | None = None,
) -> Any:
    """Execute a ClickHouse SQL query and return results as a Polars DataFrame."""
    pl = _import_polars()
    if client is None:
        try:
            ch = importlib.import_module("clickhouse_connect")
        except ModuleNotFoundError as exc:
            raise ImportError(
                "read_clickhouse requires 'clickhouse-connect' to be installed"
            ) from exc
        client = ch.get_client(host=host, port=port, database=database)

    res = client.query(query)
    return pl.DataFrame(res.result_rows, schema=list(res.column_names), orient="row")
