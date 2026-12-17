"""Fetch a fixed daily OHLCV window for a Yahoo Finance symbol and write a CSV snapshot.

The demo uses a committed snapshot so runs are reproducible offline. Re-run this
script only when the snapshot needs to be refreshed.
"""

from __future__ import annotations

import argparse
import csv
import json
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

DEFAULT_SYMBOL = "BTC-USD"
DEFAULT_START = "2024-01-01"
DEFAULT_END = "2025-01-01"
DEFAULT_OUT = Path(__file__).resolve().parent / "data" / "btc_usd_daily_2024.csv"

CHART_URL = (
    "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
    "?interval=1d&period1={start}&period2={end}"
)

COLUMNS = ("date", "open", "high", "low", "close", "volume")


def _epoch(value: str) -> int:
    return int(datetime.fromisoformat(value).replace(tzinfo=UTC).timestamp())


def fetch_ohlcv(symbol: str, start: str, end: str) -> list[dict[str, Any]]:
    """Download daily candles for symbol between start and end (exclusive end)."""
    url = CHART_URL.format(symbol=symbol, start=_epoch(start), end=_epoch(end))
    request = urllib.request.Request(url, headers={"User-Agent": "flowforge-demo/0.1"})
    with urllib.request.urlopen(request, timeout=30) as response:
        payload = json.load(response)

    results = payload.get("chart", {}).get("result") or []
    if not results:
        raise RuntimeError(f"Yahoo Finance returned no chart data for {symbol}")
    result = results[0]
    timestamps = result.get("timestamp") or []
    quote = (result.get("indicators", {}).get("quote") or [{}])[0]

    rows: list[dict[str, Any]] = []
    end_date = datetime.fromisoformat(end).date()
    for index, timestamp in enumerate(timestamps):
        candle_date = datetime.fromtimestamp(timestamp, tz=UTC).date()
        if candle_date >= end_date:
            continue
        candle = {
            "date": candle_date.isoformat(),
            "open": quote.get("open", [])[index],
            "high": quote.get("high", [])[index],
            "low": quote.get("low", [])[index],
            "close": quote.get("close", [])[index],
            "volume": quote.get("volume", [])[index],
        }
        if any(candle[column] is None for column in COLUMNS[1:]):
            continue
        rows.append(candle)
    return rows


def write_csv(rows: list[dict[str, Any]], output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbol", default=DEFAULT_SYMBOL)
    parser.add_argument("--start", default=DEFAULT_START)
    parser.add_argument("--end", default=DEFAULT_END)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()

    rows = fetch_ohlcv(args.symbol, args.start, args.end)
    if not rows:
        raise RuntimeError("no rows fetched")
    write_csv(rows, args.out)
    print(f"wrote {len(rows)} rows for {args.symbol} to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
