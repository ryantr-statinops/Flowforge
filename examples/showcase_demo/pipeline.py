"""Showcase demo: BTC-USD daily research pipeline with Merkle caching and quality gates."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from flowforge import task, workflow

DATA_PATH = Path(__file__).resolve().parent / "data" / "btc_usd_daily_2024.csv"

Row = dict[str, Any]


@task(cache=True)
def ingest_ohlcv(path: str = str(DATA_PATH)) -> list[Row]:
    """Load the committed Yahoo Finance snapshot as typed candles."""
    with open(path, newline="") as handle:
        return [
            {
                "date": record["date"],
                "open": float(record["open"]),
                "high": float(record["high"]),
                "low": float(record["low"]),
                "close": float(record["close"]),
                "volume": float(record["volume"]),
            }
            for record in csv.DictReader(handle)
        ]


@task(cache=True)
def clean_ohlcv(rows: list[Row]) -> list[Row]:
    """Sort chronologically, deduplicate dates, and drop invalid candles."""
    seen: set[str] = set()
    cleaned: list[Row] = []
    for row in sorted(rows, key=lambda item: item["date"]):
        if row["date"] in seen or row["close"] <= 0 or row["high"] < row["low"]:
            continue
        seen.add(row["date"])
        cleaned.append(row)
    return cleaned


@workflow(name="btc_research_demo", concurrency_limit=8)
def btc_research_pipeline(
    path: str = str(DATA_PATH),
    partition_key: str | None = None,
) -> list[Row]:
    rows = ingest_ohlcv(path=path)
    return clean_ohlcv(rows=rows)
