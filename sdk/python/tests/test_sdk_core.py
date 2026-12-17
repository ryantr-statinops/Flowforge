"""Comprehensive unit tests for Flowforge Python SDK core."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from flowforge import (
    CycleDetectedError,
    FlowforgeConfig,
    LocalRunner,
    Partition,
    QualityGateError,
    TaskTimeoutError,
    quality_gate,
    task,
    workflow,
)
from flowforge.client import FlowforgeClient
from flowforge.dag import topological_order
from flowforge.hashing import canonical_json_bytes, compute_ast_hash
from flowforge.io import LocalArtifactStore
from flowforge.models import ResourceSpec, TaskSpec


def test_ast_hash_ignores_comments_and_docstrings(tmp_path: Path) -> None:
    import importlib.util

    def load_fn(filename: str, source: str) -> Any:
        p = tmp_path / filename
        p.write_text(source, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(filename[:-3], p)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod.calc

    fn1 = load_fn(
        "m1.py",
        'def calc(x: int) -> int:\n    """First docstring."""\n    # comment one\n    return x + 1\n',
    )
    fn2 = load_fn(
        "m2.py",
        'def calc(x: int) -> int:\n    """Different docstring."""\n    # another comment\n    return x + 1\n',
    )
    fn3 = load_fn(
        "m3.py",
        "def calc(x: int) -> int:\n    return x + 2\n",
    )

    assert compute_ast_hash(fn1) == compute_ast_hash(fn2)
    assert compute_ast_hash(fn1) != compute_ast_hash(fn3)


def test_canonical_json_sorts_keys() -> None:
    a = canonical_json_bytes({"z": 1, "a": 2})
    b = canonical_json_bytes({"a": 2, "z": 1})
    assert a == b


def test_resource_spec_shorthand() -> None:
    res = ResourceSpec.from_dict({"cpu": 4, "ram": "8GB", "gpu": True})
    assert res.cpu_cores == 4
    assert res.memory_mb == 8192
    assert res.gpu_required is True


def test_partition_key_canonical_order() -> None:
    p = Partition(
        business_date="2026-12-01",
        ticker="BTC-USDT",
        extra={"venue": "binance", "desk": "quant"},
    )
    assert p.key() == "business_date=2026-12-01|ticker=BTC-USDT|desk=quant|venue=binance"


def test_workflow_compile_and_local_runner_with_cache() -> None:
    calls: dict[str, int] = {"fetch": 0, "calc": 0}

    @task(cache=True)
    def fetch(ticker: str) -> list[float]:
        calls["fetch"] += 1
        return [100.0, 102.0] if ticker == "BTC" else [10.0, 12.0]

    @task(cache=True)
    def calc(prices: list[float]) -> float:
        calls["calc"] += 1
        return sum(prices) / len(prices)

    @workflow(name="quant_test_wf")
    def pipeline(ticker: str = "BTC", partition_key: str | None = None) -> float:
        raw = fetch(ticker)
        return calc(raw)

    # Direct task call outside @workflow
    assert fetch("BTC") == [100.0, 102.0]
    calls["fetch"] = 0

    spec, nodes, terminal = pipeline.trace(ticker="BTC", partition_key="business_date=2026-12-01")
    assert spec.metadata.partition_key == "business_date=2026-12-01"
    assert [t.task_id for t in spec.tasks] == ["fetch", "calc"]
    assert terminal == "calc"

    runner = LocalRunner(enable_cache=True)
    first_res = runner.execute(spec, nodes)
    assert first_res["calc"] == 101.0
    assert calls == {"fetch": 1, "calc": 1}
    assert runner.last_cache_hits == set()
    first_hashes = dict(runner.last_merkle_hashes)
    assert set(first_hashes) == {"fetch", "calc"}

    second_res = runner.execute(spec, nodes)
    assert second_res["calc"] == 101.0
    assert calls == {"fetch": 1, "calc": 1}
    assert runner.last_cache_hits == {"fetch", "calc"}
    assert runner.last_merkle_hashes == first_hashes


def test_local_runner_retries_transient_failures() -> None:
    calls = {"n": 0}

    @task(cache=False, retries=3)
    def flaky() -> str:
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("transient")
        return "ok"

    @workflow(name="retry_wf")
    def pipeline() -> str:
        return flaky()

    spec, nodes, _ = pipeline.trace()
    assert LocalRunner().execute(spec, nodes)["flaky"] == "ok"
    assert calls["n"] == 3


def test_local_runner_enforces_task_timeout() -> None:
    @task(cache=False, timeout_seconds=1)
    def slow() -> str:
        time.sleep(1.5)
        return "late"

    @workflow(name="timeout_wf")
    def pipeline() -> str:
        return slow()

    spec, nodes, _ = pipeline.trace()
    runner = LocalRunner()
    with pytest.raises(TaskTimeoutError, match="timed out"):
        runner.execute(spec, nodes)


def test_quality_gate_halts_pipeline_fail_fast() -> None:
    downstream_called = False

    @task(cache=False)
    def ingest() -> dict[str, Any]:
        return {"rows": 0}

    @quality_gate(description="Must have at least 1 row")
    def check_non_empty(payload: dict[str, Any]) -> bool:
        return int(payload["rows"]) > 0

    @task(cache=False)
    def compute(ok: bool) -> str:
        nonlocal downstream_called
        downstream_called = True
        return f"done:{ok}"

    @workflow(name="gated_wf")
    def gated_wf() -> str:
        raw = ingest()
        ok = check_non_empty(raw)
        return compute(ok)  # type: ignore[arg-type]

    with pytest.raises(QualityGateError, match="Must have at least 1 row"):
        gated_wf.run()

    assert downstream_called is False


def test_topological_order_detects_cycle() -> None:
    t1 = TaskSpec(task_id="a", entrypoint="m:a", ast_hash="1", dependencies=["b"])
    t2 = TaskSpec(task_id="b", entrypoint="m:b", ast_hash="2", dependencies=["a"])
    with pytest.raises(CycleDetectedError):
        topological_order([t1, t2])


def test_local_artifact_store_deduplication(tmp_path: Path) -> None:
    store = LocalArtifactStore(tmp_path / "artifacts")
    src = tmp_path / "sample.parquet"
    src.write_bytes(b"PARQUET_BYTES_V1")

    ref1 = store.put_file("ohlcv", src)
    ref2 = store.put_file("ohlcv_copy", src)

    assert ref1.checksum == ref2.checksum
    assert ref1.size_bytes == len(b"PARQUET_BYTES_V1")
    assert store.exists(ref1.checksum, suffix=".parquet")


def test_remote_client_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/v1/workflows":
            return httpx.Response(200, json={"workflow_id": "wf_1", "status": "SUBMITTED"})
        if request.method == "GET" and request.url.path == "/v1/workflows/wf_1":
            return httpx.Response(200, json={"workflow_id": "wf_1", "status": "RUNNING"})
        return httpx.Response(404, json={"error": "not found"})

    transport = httpx.MockTransport(handler)
    client = FlowforgeClient(FlowforgeConfig(auth_token="secret"))
    monkeypatch.setattr(
        client, "_client", httpx.Client(base_url="http://test", transport=transport)
    )

    @task
    def step() -> int:
        return 1

    @workflow
    def wf() -> int:
        return step()

    spec = wf.compile()
    assert client.submit_workflow(spec)["status"] == "SUBMITTED"
    assert client.get_workflow("wf_1")["status"] == "RUNNING"
    client.close()
