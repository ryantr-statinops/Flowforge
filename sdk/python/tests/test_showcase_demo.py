"""Tests for the showcase demo pipeline under examples/showcase_demo."""

from __future__ import annotations

import importlib.util
import json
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


def test_workflow_returns_deterministic_metrics(tmp_path: Path) -> None:
    first = pipeline.btc_research_pipeline.run(artifact_root=str(tmp_path))
    second = pipeline.btc_research_pipeline.run(artifact_root=str(tmp_path))
    assert first == second
    assert first["metrics"]["trades"] >= 5
    assert first["metrics"]["max_drawdown"] >= -0.5
    assert first["quality"]["rows"] == 366
    assert first["quality"]["null_rate"] == 0.0


def test_partition_writer_is_idempotent(tmp_path: Path) -> None:
    key = "business_date=2024-01-02|ticker=BTC-USD"
    metrics = {"trades": 3.0, "total_return": 0.1}
    quality = {"rows": 30, "null_rate": 0.0}
    first = pipeline.write_partition_artifact(
        partition_key=key, result=metrics, quality=quality, root=str(tmp_path)
    )
    second = pipeline.write_partition_artifact(
        partition_key=key, result=metrics, quality=quality, root=str(tmp_path)
    )
    assert first == second
    files = list((tmp_path / "partitions").glob("*.json"))
    assert len(files) == 1
    assert not list((tmp_path / "partitions").glob("*.tmp"))
    payload = json.loads(files[0].read_text())
    assert payload == {"partition_key": key, "metrics": metrics, "quality": quality}


def test_quality_gate_rejects_a_sparse_strategy() -> None:
    with pytest.raises(QualityGateError):
        pipeline.btc_research_pipeline.run(min_trades=100)


def _valid_row(day: str = "2024-01-02") -> dict[str, object]:
    return {"date": day, "open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0}


def test_quality_gate_rejects_missing_columns() -> None:
    rows = [{"date": "2024-01-02", "open": 1.0} for _ in range(30)]
    with pytest.raises(QualityGateError, match="missing columns"):
        pipeline.validate_quality(rows=rows)


def test_quality_gate_rejects_non_numeric_values() -> None:
    rows = [_valid_row() for _ in range(30)]
    rows[0]["close"] = "not-a-number"
    with pytest.raises(QualityGateError, match="not numeric"):
        pipeline.validate_quality(rows=rows)


def test_quality_gate_rejects_excess_nulls() -> None:
    rows = [_valid_row() for _ in range(30)]
    rows[0]["date"] = None
    with pytest.raises(QualityGateError, match="null rate"):
        pipeline.validate_quality(rows=rows, max_null_rate=0.0)


def test_quality_gate_rejects_unexpected_row_count() -> None:
    rows = [_valid_row() for _ in range(5)]
    with pytest.raises(QualityGateError, match="row count"):
        pipeline.validate_quality(rows=rows)


def test_workflow_metadata_carries_sla() -> None:
    spec = pipeline.btc_research_pipeline.compile(sla_seconds=2.5)
    assert spec.metadata.sla_seconds == 2.5


def test_quality_summary_reports_the_window() -> None:
    rows = [_valid_row(f"2024-01-{day:02d}") for day in range(1, 11)]
    summary = pipeline.summarize_quality(rows=rows)
    assert summary["rows"] == 10
    assert summary["null_rate"] == 0.0
    assert summary["date_min"] == "2024-01-01"
    assert summary["date_max"] == "2024-01-10"
