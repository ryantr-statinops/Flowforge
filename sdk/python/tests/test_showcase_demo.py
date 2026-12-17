"""Tests for the showcase demo pipeline under examples/showcase_demo."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest

from flowforge.exceptions import QualityGateError

PIPELINE_PATH = Path(__file__).resolve().parents[3] / "examples" / "showcase_demo" / "pipeline.py"


def _load_pipeline() -> ModuleType:
    spec = importlib.util.spec_from_file_location("showcase_demo_pipeline", PIPELINE_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


pipeline = _load_pipeline()


def test_ingest_loads_the_committed_snapshot() -> None:
    rows = pipeline.ingest_ohlcv()
    assert len(rows) == 366
    assert rows[0]["date"] == "2024-01-01"
    assert rows[-1]["date"] == "2024-12-31"
    assert all(row["close"] > 0 for row in rows)


def test_clean_deduplicates_and_drops_invalid_candles() -> None:
    valid = {
        "date": "2024-01-02",
        "open": 1.0,
        "high": 2.0,
        "low": 0.5,
        "close": 1.5,
        "volume": 10.0,
    }
    duplicate = {**valid, "close": 9.9}
    negative = {**valid, "date": "2024-01-03", "close": -1.0}
    inverted = {**valid, "date": "2024-01-04", "high": 0.1, "low": 5.0}
    cleaned = pipeline.clean_ohlcv(rows=[valid, duplicate, negative, inverted])
    assert [row["date"] for row in cleaned] == ["2024-01-02"]
    assert cleaned[0]["close"] == 1.5


def test_workflow_returns_deterministic_metrics() -> None:
    first = pipeline.btc_research_pipeline.run()
    second = pipeline.btc_research_pipeline.run()
    assert first == second
    assert first["trades"] >= 5
    assert first["max_drawdown"] >= -0.5


def test_quality_gate_rejects_a_sparse_strategy() -> None:
    with pytest.raises(QualityGateError):
        pipeline.btc_research_pipeline.run(min_trades=100)
