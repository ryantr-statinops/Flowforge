"""Trace ID propagation through the Python worker and HTTP client."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest

from flowforge.client import FlowforgeClient
from flowforge.config import FlowforgeConfig
from flowforge.decorators import task, workflow
from flowforge.worker.agent import FlowforgeWorker, _lease_trace_id


def _write_task_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    mod = tmp_path / "trace_tasks.py"
    mod.write_text(
        "\n".join(
            [
                "def compute(x: int) -> int:",
                '    print(f"trace compute x={x}")',
                "    return x * 2",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))


class _FakeLogsChannel:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    def stream_unary(self, method: str, **_kwargs: Any) -> Any:
        def call(chunks: Any, metadata: Any = None) -> dict[str, Any]:
            self.sent = list(chunks)
            return {"received_chunks": len(self.sent)}

        return call


def _run_lease(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    lease: dict[str, Any],
    channel: Any = None,
) -> tuple[FlowforgeWorker, dict[str, Any]]:
    _write_task_module(tmp_path, monkeypatch)
    worker = FlowforgeWorker(isolate_subprocess=False, auth_token="t")
    worker._execute_lease(lease, channel)
    message: dict[str, Any] = worker._outbound.get(timeout=5)
    return worker, message


def test_lease_trace_id_extraction() -> None:
    assert _lease_trace_id({"trace_id": "abc-123-trace"}) == "abc-123-trace"
    assert _lease_trace_id({}) == ""
    assert _lease_trace_id({"trace_id": None}) == ""


def test_worker_reads_trace_id_from_lease(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    worker, message = _run_lease(
        tmp_path,
        monkeypatch,
        {
            "lease_id": "lease_1",
            "workflow_id": "wf_trace",
            "task_id": "compute",
            "entrypoint": "trace_tasks:compute",
            "params_json": '{"x": 21}',
            "trace_id": "worker-trace-001",
        },
    )
    assert worker._last_trace_id == "worker-trace-001"
    assert message["completion"]["status"] == "SUCCESS"
    assert message["completion"]["trace_id"] == "worker-trace-001"


def test_worker_includes_trace_id_in_log_chunks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    channel = _FakeLogsChannel()
    _run_lease(
        tmp_path,
        monkeypatch,
        {
            "lease_id": "lease_2",
            "workflow_id": "wf_trace",
            "task_id": "compute",
            "entrypoint": "trace_tasks:compute",
            "params_json": '{"x": 7}',
            "trace_id": "worker-trace-002",
        },
        channel=channel,
    )
    assert channel.sent, "expected at least one streamed log chunk"
    for chunk in channel.sent:
        assert chunk["trace_id"] == "worker-trace-002"
        assert chunk["workflow_id"] == "wf_trace"


def test_client_sends_trace_id_header(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["x-trace-id"] = request.headers.get("x-trace-id", "")
        return httpx.Response(200, json={"workflow_id": "wf_1", "status": "RUNNING"})

    client = FlowforgeClient(FlowforgeConfig(auth_token="secret"))
    monkeypatch.setattr(
        client,
        "_client",
        httpx.Client(base_url="http://test", transport=httpx.MockTransport(handler)),
    )

    @task
    def step() -> int:
        return 1

    @workflow
    def wf() -> int:
        return step()

    resp = client.submit_workflow(wf.compile(), trace_id="client-trace-009")
    assert resp["workflow_id"] == "wf_1"
    assert seen["x-trace-id"] == "client-trace-009"
    client.close()
