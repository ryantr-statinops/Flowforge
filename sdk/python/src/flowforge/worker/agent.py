"""Bidirectional gRPC worker agent connecting to the Go Coordinator."""

from __future__ import annotations

import contextlib
import importlib
import io
import os
import queue
import signal
import socket
import subprocess
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import grpc  # type: ignore[import-untyped]
import orjson

from flowforge.exceptions import QualityGateError
from flowforge.worker.sandbox import run_in_subprocess


def _json_serialize(payload: dict[str, Any]) -> bytes:
    return orjson.dumps(payload)


def _json_deserialize(raw: bytes) -> dict[str, Any]:
    data: dict[str, Any] = orjson.loads(raw)
    return data


def _lease_trace_id(lease: dict[str, Any]) -> str:
    """Extract the trace ID the coordinator attached to a lease, if any."""
    value = lease.get("trace_id")
    return str(value) if value else ""


def _resolve_entrypoint(entrypoint: str) -> Callable[..., Any]:
    if ":" not in entrypoint:
        raise ValueError(f"Invalid entrypoint '{entrypoint}', expected 'module:func'")
    mod_name, attr_path = entrypoint.split(":", 1)
    obj: Any = importlib.import_module(mod_name)
    for part in attr_path.split("."):
        obj = getattr(obj, part)
    if not callable(obj):
        raise TypeError(f"Entrypoint '{entrypoint}' is not callable")
    return obj  # type: ignore[no-any-return]


class FlowforgeWorker:
    """Stateless Python execution worker communicating via persistent gRPC streams."""

    def __init__(
        self,
        *,
        coordinator_addr: str = "localhost:9090",
        worker_id: str | None = None,
        cpu_cores: int | None = None,
        memory_mb: int = 4096,
        isolate_subprocess: bool = True,
        auth_token: str | None = None,
    ) -> None:
        self.coordinator_addr = coordinator_addr
        self.worker_id = worker_id or f"worker_{uuid.uuid4().hex[:8]}"
        self.cpu_cores = cpu_cores or (os.cpu_count() or 2)
        self.memory_mb = memory_mb
        self.isolate_subprocess = isolate_subprocess
        self.auth_token = (
            auth_token if auth_token is not None else os.getenv("FLOWFORGE_AUTH_TOKEN")
        )
        self._session_token: str | None = None
        self._stop_event = threading.Event()
        self._preempted = threading.Event()
        self._active_lock = threading.Lock()
        self._active_proc: subprocess.Popen[str] | None = None
        self._last_trace_id: str = ""
        self._outbound: queue.Queue[dict[str, Any] | None] = queue.Queue()

    def stop(self) -> None:
        """Signal the worker loop to exit gracefully."""
        self._stop_event.set()
        self._outbound.put(None)

    def preempt_and_stop(self) -> None:
        """Terminate any active task subprocess, emit PREEMPTED, and stop the worker."""
        self._preempted.set()
        with self._active_lock:
            proc = self._active_proc
        if proc is not None and proc.poll() is None:
            proc.terminate()
        else:
            self.stop()

    def run_forever(self) -> None:
        """Register with the Coordinator and process leased tasks until stopped."""
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, lambda *_: self.preempt_and_stop())
            signal.signal(signal.SIGINT, lambda *_: self.preempt_and_stop())

        channel = grpc.insecure_channel(self.coordinator_addr)
        try:
            register_rpc = channel.unary_unary(
                "/flowforge.v1.ExecutionService/RegisterWorker",
                request_serializer=_json_serialize,
                response_deserializer=_json_deserialize,
            )
            reg_resp: dict[str, Any] = register_rpc(
                {
                    "worker_id": self.worker_id,
                    "hostname": socket.gethostname(),
                    "total_cpu_cores": self.cpu_cores,
                    "total_memory_mb": self.memory_mb,
                    "gpu_available": False,
                    "version": "0.1.0",
                },
                metadata=self._rpc_metadata(include_session=False),
            )
            if not reg_resp.get("accepted"):
                raise RuntimeError(f"Worker registration rejected: {reg_resp.get('reject_reason')}")
            session_token = str(reg_resp.get("session_token") or "")
            if not session_token:
                raise RuntimeError("Worker registration did not return a session token")
            self._session_token = session_token

            heartbeat_sec = max(1.0, float(reg_resp.get("heartbeat_interval_ms", 5000)) / 1000.0)
            self._outbound.put({"worker_id": self.worker_id})

            hb_thread = threading.Thread(
                target=self._heartbeat_loop, args=(heartbeat_sec,), daemon=True
            )
            hb_thread.start()

            session_rpc = channel.stream_stream(
                "/flowforge.v1.ExecutionService/EstablishSession",
                request_serializer=_json_serialize,
                response_deserializer=_json_deserialize,
            )

            responses = session_rpc(
                self._outbound_iter(),
                metadata=self._rpc_metadata(include_session=True),
            )
            for msg in responses:
                if self._stop_event.is_set():
                    break
                lease = msg.get("lease")
                if isinstance(lease, dict):
                    self._execute_lease(lease, channel)
        finally:
            self._stop_event.set()
            channel.close()

    def _rpc_metadata(self, *, include_session: bool) -> list[tuple[str, str]]:
        metadata: list[tuple[str, str]] = []
        if self.auth_token:
            metadata.append(("authorization", f"Bearer {self.auth_token}"))
        if include_session and self._session_token:
            metadata.append(("x-worker-id", self.worker_id))
            metadata.append(("x-worker-token", self._session_token))
        return metadata

    def _outbound_iter(self) -> Iterator[dict[str, Any]]:
        while True:
            item = self._outbound.get()
            if item is None:
                break
            yield item

    def _heartbeat_loop(self, interval_sec: float) -> None:
        while not self._stop_event.wait(interval_sec):
            self._outbound.put(
                {
                    "worker_id": self.worker_id,
                    "heartbeat": {
                        "timestamp_unix_ms": int(time.time() * 1000),
                        "active_tasks": 0,
                        "available_cpu_cores": self.cpu_cores,
                        "available_memory_mb": self.memory_mb,
                    },
                }
            )

    def _execute_lease(self, lease: dict[str, Any], channel: grpc.Channel | None = None) -> None:
        lease_id = str(lease["lease_id"])
        workflow_id = str(lease.get("workflow_id", ""))
        trace_id = _lease_trace_id(lease)
        self._last_trace_id = trace_id
        task_id = str(lease["task_id"])
        attempt = int(lease.get("attempt", 1))
        entrypoint = str(lease["entrypoint"])
        params_raw = str(lease.get("params_json") or "{}")
        start_ns = time.perf_counter_ns()
        stdout_text = ""
        stderr_text = ""

        if self.isolate_subprocess:

            def _on_spawn(proc: subprocess.Popen[str]) -> None:
                with self._active_lock:
                    self._active_proc = proc

            res = run_in_subprocess(entrypoint, params_raw, on_spawn=_on_spawn)
            with self._active_lock:
                self._active_proc = None

            elapsed_ms = (time.perf_counter_ns() - start_ns) // 1_000_000
            stdout_text = res.stdout
            stderr_text = res.stderr

            self._flush_logs(
                channel=channel,
                lease_id=lease_id,
                workflow_id=workflow_id,
                task_id=task_id,
                trace_id=trace_id,
                attempt=attempt,
                stdout_text=stdout_text,
                stderr_text=stderr_text,
            )
            if res.preempted or self._preempted.is_set():
                self._outbound.put(
                    {
                        "worker_id": self.worker_id,
                        "completion": {
                            "lease_id": lease_id,
                            "task_id": task_id,
                            "trace_id": trace_id,
                            "status": "PREEMPTED",
                            "error_message": res.error_message or "worker preempted",
                            "execution_time_ms": elapsed_ms,
                        },
                    }
                )
                self.stop()
                return

            if res.ok:
                self._outbound.put(
                    {
                        "worker_id": self.worker_id,
                        "completion": {
                            "lease_id": lease_id,
                            "task_id": task_id,
                            "trace_id": trace_id,
                            "status": "SUCCESS",
                            "execution_time_ms": elapsed_ms,
                            "output_artifacts": res.output_artifacts,
                        },
                    }
                )
            else:
                self._outbound.put(
                    {
                        "worker_id": self.worker_id,
                        "completion": {
                            "lease_id": lease_id,
                            "task_id": task_id,
                            "trace_id": trace_id,
                            "status": "FAILED",
                            "error_message": res.error_message,
                            "execution_time_ms": elapsed_ms,
                        },
                    }
                )
            return

        stdout_buf = io.StringIO()
        stderr_buf = io.StringIO()
        completion: dict[str, Any]
        try:
            fn = _resolve_entrypoint(entrypoint)
            params: dict[str, Any] = orjson.loads(params_raw) if params_raw else {}
            with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
                result = fn(**params)
            elapsed_ms = (time.perf_counter_ns() - start_ns) // 1_000_000
            out_artifacts: dict[str, str] = {}
            if isinstance(result, str):
                out_artifacts["return"] = result
            elif result is not None:
                out_artifacts["return_json"] = orjson.dumps(result).decode("utf-8")
            completion = {
                "lease_id": lease_id,
                "task_id": task_id,
                "trace_id": trace_id,
                "status": "SUCCESS",
                "execution_time_ms": elapsed_ms,
                "output_artifacts": out_artifacts,
            }
        except (QualityGateError, Exception) as exc:
            elapsed_ms = (time.perf_counter_ns() - start_ns) // 1_000_000
            completion = {
                "lease_id": lease_id,
                "task_id": task_id,
                "trace_id": trace_id,
                "status": "FAILED",
                "error_message": str(exc),
                "execution_time_ms": elapsed_ms,
            }
        self._flush_logs(
            channel=channel,
            lease_id=lease_id,
            workflow_id=workflow_id,
            task_id=task_id,
            trace_id=trace_id,
            attempt=attempt,
            stdout_text=stdout_buf.getvalue(),
            stderr_text=stderr_buf.getvalue(),
        )
        self._outbound.put({"worker_id": self.worker_id, "completion": completion})

    def _flush_logs(
        self,
        *,
        channel: grpc.Channel | None,
        lease_id: str,
        workflow_id: str,
        task_id: str,
        trace_id: str,
        attempt: int,
        stdout_text: str,
        stderr_text: str,
    ) -> None:
        if channel is None or not workflow_id:
            return
        chunks: list[dict[str, Any]] = []
        now_ms = int(time.time() * 1000)
        for stream_name, text in (("stdout", stdout_text), ("stderr", stderr_text)):
            for line in text.splitlines():
                chunks.append(
                    {
                        "workflow_id": workflow_id,
                        "task_id": task_id,
                        "lease_id": lease_id,
                        "trace_id": trace_id,
                        "attempt": attempt,
                        "timestamp_unix_ms": now_ms,
                        "stream": stream_name,
                        "line": line,
                    }
                )
        if not chunks:
            return
        try:
            stream_logs_rpc = channel.stream_unary(
                "/flowforge.v1.ExecutionService/StreamTaskLogs",
                request_serializer=_json_serialize,
                response_deserializer=_json_deserialize,
            )
            stream_logs_rpc(
                iter(chunks),
                metadata=self._rpc_metadata(include_session=True),
            )
        except grpc.RpcError:
            pass
