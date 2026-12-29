"""Trace ID propagation through the Python worker and HTTP client."""

from __future__ import annotations

import signal
import threading
import time
from pathlib import Path
from typing import Any

import grpc  # type: ignore[import-untyped]
import httpx
import pytest

from flowforge.client import FlowforgeClient
from flowforge.config import FlowforgeConfig
from flowforge.decorators import task, workflow
from flowforge.worker.agent import FlowforgeWorker, _lease_trace_id, _resolve_entrypoint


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


def test_resolve_entrypoint_errors() -> None:
    with pytest.raises(ValueError, match="module:func"):
        _resolve_entrypoint("no-colon")
    with pytest.raises(TypeError, match="not callable"):
        _resolve_entrypoint("os:pathsep")


def test_worker_rpc_metadata_variants() -> None:
    authed = FlowforgeWorker(isolate_subprocess=False, auth_token="tok")
    authed._session_token = "session-1"
    meta = authed._rpc_metadata(include_session=True)
    assert ("authorization", "Bearer tok") in meta
    assert ("x-worker-id", authed.worker_id) in meta
    assert ("x-worker-token", "session-1") in meta

    bare = FlowforgeWorker(isolate_subprocess=False, auth_token="tok")
    assert bare._rpc_metadata(include_session=True) == [("authorization", "Bearer tok")]

    anonymous = FlowforgeWorker(isolate_subprocess=False, auth_token="")
    anonymous._session_token = None
    assert anonymous._rpc_metadata(include_session=True) == []


def test_preempt_and_stop_without_active_process() -> None:
    worker = FlowforgeWorker(isolate_subprocess=False, auth_token="t")
    worker.preempt_and_stop()
    assert worker._preempted.is_set()
    assert worker._stop_event.is_set()


def test_preempt_and_stop_terminates_active_process() -> None:
    terminated: list[bool] = []

    class _FakeProc:
        def poll(self) -> None:
            return None

        def terminate(self) -> None:
            terminated.append(True)

    worker = FlowforgeWorker(isolate_subprocess=False, auth_token="t")
    worker._active_proc = _FakeProc()  # type: ignore[assignment]
    worker.preempt_and_stop()
    assert terminated == [True]
    assert worker._preempted.is_set()


def test_heartbeat_loop_enqueues_heartbeats() -> None:
    worker = FlowforgeWorker(isolate_subprocess=False, auth_token="t")
    thread = threading.Thread(target=worker._heartbeat_loop, args=(0.01,), daemon=True)
    thread.start()
    deadline = time.monotonic() + 5.0
    seen: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        item = worker._outbound.get(timeout=1.0)
        if item is None:
            continue
        seen.append(item)
        if "heartbeat" in item:
            break
    worker.stop()
    thread.join(timeout=2.0)
    assert seen and "heartbeat" in seen[-1]
    assert seen[-1]["worker_id"] == worker.worker_id


class _BoomRpcError(grpc.RpcError):
    pass


class _FailingLogsChannel:
    def stream_unary(self, method: str, **_kwargs: Any) -> Any:
        def call(chunks: Any, metadata: Any = None) -> Any:
            raise _BoomRpcError()

        return call


def test_flush_logs_swallows_rpc_errors() -> None:
    worker = FlowforgeWorker(isolate_subprocess=False, auth_token="t")
    worker._flush_logs(
        channel=_FailingLogsChannel(),
        lease_id="lease_1",
        workflow_id="wf_1",
        task_id="t1",
        trace_id="trace-1",
        attempt=1,
        stdout_text="hello\nworld\n",
        stderr_text="",
    )  # must not raise


def _write_agent_task_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "agent_tasks.py").write_text(
        "\n".join(
            [
                "import os",
                "import signal",
                "",
                "",
                "def boom() -> None:",
                "    raise RuntimeError('agent boom')",
                "",
                "",
                "def self_kill() -> None:",
                "    os.kill(os.getpid(), signal.SIGKILL)",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))


def test_execute_lease_subprocess_failure_and_kill(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_agent_task_module(tmp_path, monkeypatch)
    worker = FlowforgeWorker(auth_token="t")  # subprocess isolation on

    worker._execute_lease(
        {
            "lease_id": "lease_boom",
            "workflow_id": "wf_agent",
            "task_id": "boom",
            "entrypoint": "agent_tasks:boom",
            "params_json": "{}",
            "trace_id": "agent-trace-1",
        }
    )
    failed: dict[str, Any] = worker._outbound.get(timeout=10)
    assert failed["completion"]["status"] == "FAILED"
    assert failed["completion"]["trace_id"] == "agent-trace-1"
    assert "agent boom" in failed["completion"]["error_message"]

    worker._execute_lease(
        {
            "lease_id": "lease_kill",
            "workflow_id": "wf_agent",
            "task_id": "self_kill",
            "entrypoint": "agent_tasks:self_kill",
            "params_json": "{}",
            "trace_id": "agent-trace-2",
        }
    )
    preempted: dict[str, Any] = worker._outbound.get(timeout=10)
    assert preempted["completion"]["status"] == "PREEMPTED"
    assert preempted["completion"]["trace_id"] == "agent-trace-2"
    assert worker._stop_event.is_set()


def test_execute_lease_inprocess_exception_reports_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "agent_tasks.py").write_text(
        "def boom() -> None:\n    raise RuntimeError('inprocess boom')\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    worker = FlowforgeWorker(isolate_subprocess=False, auth_token="t")
    worker._execute_lease(
        {
            "lease_id": "lease_inproc",
            "workflow_id": "wf_agent",
            "task_id": "boom",
            "entrypoint": "agent_tasks:boom",
            "params_json": "{}",
            "trace_id": "agent-trace-3",
        }
    )
    message: dict[str, Any] = worker._outbound.get(timeout=5)
    assert message["completion"]["status"] == "FAILED"
    assert message["completion"]["trace_id"] == "agent-trace-3"
    assert "inprocess boom" in message["completion"]["error_message"]


class _RejectingChannel:
    def __init__(self) -> None:
        self.closed = False

    def unary_unary(self, method: str, **_kwargs: Any) -> Any:
        def call(req: Any, metadata: Any = None) -> dict[str, Any]:
            return {"accepted": False, "reject_reason": "no capacity"}

        return call

    def close(self) -> None:
        self.closed = True


def test_run_forever_registration_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    channel = _RejectingChannel()
    monkeypatch.setattr(grpc, "insecure_channel", lambda addr: channel)
    old_term = signal.getsignal(signal.SIGTERM)
    old_int = signal.getsignal(signal.SIGINT)
    worker = FlowforgeWorker(isolate_subprocess=False, auth_token="t")
    try:
        with pytest.raises(RuntimeError, match="registration rejected"):
            worker.run_forever()
    finally:
        signal.signal(signal.SIGTERM, old_term)  # type: ignore[arg-type]
        signal.signal(signal.SIGINT, old_int)  # type: ignore[arg-type]
    assert channel.closed is True
    assert worker._stop_event.is_set()
