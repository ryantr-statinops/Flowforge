"""Showcase demo: BTC-USD daily research pipeline with Merkle caching and quality gates."""

from __future__ import annotations

import csv
import json
import math
import os
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from flowforge import quality_gate, task, workflow

DATA_PATH = Path(__file__).resolve().parent / "data" / "btc_usd_daily_2024.csv"
ARTIFACT_ROOT = Path(__file__).resolve().parents[2] / ".demo"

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


@task(cache=True)
def select_window(
    rows: list[Row],
    partition_date: str | None = None,
    window_days: int = 30,
) -> list[Row]:
    """Keep the trailing window that ends on partition_date, inclusive."""
    if partition_date is None:
        return rows
    end = date.fromisoformat(partition_date)
    start = end - timedelta(days=window_days - 1)
    return [row for row in rows if start <= date.fromisoformat(row["date"]) <= end]


@quality_gate(description="Rows must match the expected schema and quality thresholds")
def validate_quality(
    rows: list[Row],
    expected_columns: tuple[str, ...] = ("date", "open", "high", "low", "close", "volume"),
    max_null_rate: float = 0.01,
    min_rows: int = 20,
    max_rows: int = 400,
) -> list[Row]:
    """Fail fast on schema drift, excessive nulls, or an unexpected row count."""
    assert rows, "no rows to validate"
    missing = [column for column in expected_columns if column not in rows[0]]
    assert not missing, f"schema drift, missing columns: {missing}"
    for row in rows:
        for column in expected_columns[1:]:
            value = row.get(column)
            assert isinstance(value, (int, float)) and not isinstance(value, bool), (
                f"schema drift, column {column} is not numeric: {value!r}"
            )
    nulls = sum(1 for row in rows for column in expected_columns if row.get(column) is None)
    null_rate = nulls / (len(rows) * len(expected_columns))
    assert null_rate <= max_null_rate, f"null rate {null_rate:.4f} above limit {max_null_rate}"
    assert min_rows <= len(rows) <= max_rows, (
        f"row count {len(rows)} outside [{min_rows}, {max_rows}]"
    )
    return rows


@task(cache=True)
def summarize_quality(
    rows: list[Row],
    expected_columns: tuple[str, ...] = ("date", "open", "high", "low", "close", "volume"),
) -> dict[str, Any]:
    """Build the quality report persisted next to each partition artifact."""
    nulls = sum(1 for row in rows for column in expected_columns if row.get(column) is None)
    return {
        "rows": len(rows),
        "columns": list(expected_columns),
        "null_rate": round(nulls / (len(rows) * len(expected_columns)), 6),
        "date_min": rows[0]["date"],
        "date_max": rows[-1]["date"],
    }


@task(cache=True)
def compute_features(
    rows: list[Row],
    short_window: int = 10,
    long_window: int = 30,
) -> list[Row]:
    """Attach moving averages, daily returns, and rolling volatility."""
    closes = [row["close"] for row in rows]
    returns: list[float] = []
    features: list[Row] = []
    for index, row in enumerate(rows):
        daily_return = 0.0 if index == 0 else (closes[index] - closes[index - 1]) / closes[index - 1]
        returns.append(daily_return)
        recent = returns[max(0, index - 19) : index + 1]
        mean = sum(recent) / len(recent)
        variance = sum((value - mean) ** 2 for value in recent) / max(1, len(recent) - 1)
        features.append(
            {
                **row,
                "return": daily_return,
                "sma_short": sum(closes[max(0, index - short_window + 1) : index + 1])
                / len(closes[max(0, index - short_window + 1) : index + 1]),
                "sma_long": sum(closes[max(0, index - long_window + 1) : index + 1])
                / len(closes[max(0, index - long_window + 1) : index + 1]),
                "volatility_20": math.sqrt(variance),
            }
        )
    return features


@task(cache=True)
def run_backtest(features: list[Row], fee_bps: float = 5.0) -> dict[str, float]:
    """Go long when the short SMA leads the long SMA, flat otherwise."""
    fee = fee_bps / 10_000.0
    equity = 1.0
    peak = 1.0
    max_drawdown = 0.0
    position = 0
    trades = 0
    strategy_returns: list[float] = []

    for row in features:
        signal = 1 if row["sma_short"] > row["sma_long"] else 0
        if signal != position:
            equity *= 1.0 - fee
            trades += 1
            position = signal
        position_return = position * row["return"]
        strategy_returns.append(position_return)
        equity *= 1.0 + position_return
        peak = max(peak, equity)
        max_drawdown = min(max_drawdown, equity / peak - 1.0)

    mean = sum(strategy_returns) / len(strategy_returns)
    variance = sum((value - mean) ** 2 for value in strategy_returns) / max(1, len(strategy_returns) - 1)
    stddev = math.sqrt(variance)
    sharpe = mean / stddev * math.sqrt(252) if stddev > 0 else 0.0
    return {
        "total_return": round(equity - 1.0, 4),
        "sharpe": round(sharpe, 3),
        "max_drawdown": round(max_drawdown, 4),
        "trades": float(trades),
    }


@quality_gate(description="Backtest must trade enough and keep drawdown bounded")
def validate_backtest(
    result: dict[str, float],
    min_trades: int = 1,
    max_drawdown: float = -0.5,
) -> dict[str, float]:
    """Fail fast when the strategy is too inactive or too risky."""
    assert result["trades"] >= min_trades, (
        f"expected at least {min_trades} trades, got {result['trades']:.0f}"
    )
    assert result["max_drawdown"] >= max_drawdown, (
        f"max drawdown {result['max_drawdown']} breached limit {max_drawdown}"
    )
    return result


@task(cache=False, retries=3)
def flaky_upstream(attempt_file: str, fail_times: int = 2) -> dict[str, Any]:
    """Fail a few times before succeeding to exercise the retry policy."""
    path = Path(attempt_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    attempt = int(path.read_text()) + 1 if path.exists() else 1
    path.write_text(str(attempt))
    if attempt <= fail_times:
        raise RuntimeError(f"transient upstream error on attempt {attempt}")
    return {"attempts": attempt, "status": "OK"}


@task(cache=False, retries=1, timeout_seconds=1)
def slow_download(seconds: float = 2.0) -> str:
    """Sleep longer than the timeout to demonstrate a hard deadline."""
    time.sleep(seconds)
    return "downloaded"


@task(cache=False)
def write_partition_artifact(
    partition_key: str,
    result: dict[str, float],
    quality: dict[str, Any],
    root: str = str(ARTIFACT_ROOT),
) -> dict[str, Any]:
    """Atomically overwrite one JSON document per partition; reruns are idempotent."""
    safe_key = partition_key.replace("|", "__").replace("=", "-").replace("/", "_")
    target = Path(root) / "partitions" / f"{safe_key}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(".tmp")
    payload = {"partition_key": partition_key, "metrics": result, "quality": quality}
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    os.replace(tmp, target)
    return payload


@workflow(name="btc_research_demo", concurrency_limit=8)
def btc_research_pipeline(
    path: str = str(DATA_PATH),
    short_window: int = 10,
    long_window: int = 30,
    fee_bps: float = 5.0,
    min_trades: int = 1,
    max_drawdown: float = -0.5,
    partition_date: str | None = None,
    window_days: int = 30,
    artifact_root: str = str(ARTIFACT_ROOT),
    retry_demo: bool = False,
    timeout_demo: bool = False,
    attempt_file: str = str(ARTIFACT_ROOT / "attempts.txt"),
    partition_key: str | None = None,
) -> dict[str, Any]:
    if partition_date is None:
        partition_date = _partition_date_from_key(partition_key)
    rows = ingest_ohlcv(path=path)
    cleaned = clean_ohlcv(rows=rows)
    window = select_window(
        rows=cleaned,
        partition_date=partition_date,
        window_days=window_days,
    )
    validated_rows = validate_quality(rows=window)
    quality = summarize_quality(rows=validated_rows)
    features = compute_features(
        rows=validated_rows,
        short_window=short_window,
        long_window=long_window,
    )
    result = run_backtest(features=features, fee_bps=fee_bps)
    validated = validate_backtest(
        result=result,
        min_trades=min_trades,
        max_drawdown=max_drawdown,
    )
    if retry_demo:
        flaky_upstream(attempt_file=attempt_file)
    if timeout_demo:
        slow_download(seconds=2.0)
    return write_partition_artifact(
        partition_key=partition_key or "ad-hoc",
        result=validated,
        quality=quality,
        root=artifact_root,
    )


def _partition_date_from_key(partition_key: str | None) -> str | None:
    """Extract the business_date component from a Flowforge partition key."""
    if not partition_key:
        return None
    parts = dict(item.split("=", 1) for item in partition_key.split("|") if "=" in item)
    return parts.get("business_date")
