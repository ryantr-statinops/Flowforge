"""Flagship Quant Backtest Demo: Multi-factor cross-asset pipeline with Merkle caching."""

from __future__ import annotations

import math
from typing import Any

from flowforge import Partition, task, workflow


@task(cache=True, estimated_duration_ms=200)
def fetch_ohlcv(ticker: str, days: int = 30) -> list[float]:
    """Generate deterministic synthetic daily close prices for demonstration."""
    base = 50000.0 if ticker == "BTC-USDT" else 3000.0
    return [round(base * (1.0 + 0.01 * math.sin(i / 3.0) + 0.002 * i), 2) for i in range(days)]


@task(cache=True, estimated_duration_ms=500, priority=10)
def compute_momentum_volatility(prices: list[float], window: int = 5) -> dict[str, Any]:
    """Compute rolling returns and annualized volatility."""
    returns = [(prices[i] - prices[i - 1]) / prices[i - 1] for i in range(1, len(prices))]
    mean_ret = sum(returns) / len(returns)
    variance = sum((r - mean_ret) ** 2 for r in returns) / max(1, len(returns) - 1)
    vol = math.sqrt(variance) * math.sqrt(252)
    momentum = (prices[-1] - prices[-window]) / prices[-window]
    return {"mean_return": mean_ret, "annualized_vol": vol, "momentum": momentum}


@task(cache=True, resources={"cpu": 2, "ram": "1GB"}, estimated_duration_ms=800)
def run_backtest(factors: dict[str, Any], risk_free_rate: float = 0.02) -> dict[str, float]:
    """Simulate strategy performance and compute Sharpe ratio."""
    ann_return = float(factors["mean_return"]) * 252.0
    vol = max(1e-6, float(factors["annualized_vol"]))
    sharpe = (ann_return - risk_free_rate) / vol
    return {
        "annualized_return": round(ann_return, 4),
        "annualized_vol": round(vol, 4),
        "sharpe_ratio": round(sharpe, 3),
    }


@workflow(name="quant_multi_factor_backtest", concurrency_limit=16)
def quant_pipeline(
    ticker: str = "BTC-USDT",
    window: int = 5,
    partition_key: str | None = None,
) -> dict[str, float]:
    prices = fetch_ohlcv(ticker=ticker, days=30)
    factors = compute_momentum_volatility(prices=prices, window=window)
    return run_backtest(factors=factors)


if __name__ == "__main__":
    p = Partition(business_date="2026-12-01", ticker="BTC-USDT")
    result = quant_pipeline.run(ticker="BTC-USDT", window=5, partition_key=p.key())
    print("Quant Backtest Result:", result)
