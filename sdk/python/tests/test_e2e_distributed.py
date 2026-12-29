"""End-to-end distributed integration test: Go Coordinator + Python Worker."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest

from flowforge import FlowforgeConfig, workflow
from flowforge.client import FlowforgeClient
from flowforge.worker import FlowforgeWorker

REPO_ROOT = Path(__file__).resolve().parents[3]
ENGINE_BIN = REPO_ROOT / "bin" / "flowforge-engine"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


ENGINE_TOKEN = "e2e-secret-token"


def _engine_env(tmp_path: Path, http_port: int, grpc_port: int, **overrides: str) -> dict[str, str]:
    env = os.environ.copy()
    env["FLOWFORGE_HTTP_ADDR"] = f"127.0.0.1:{http_port}"
    env["FLOWFORGE_GRPC_ADDR"] = f"127.0.0.1:{grpc_port}"
    env["FLOWFORGE_ARTIFACT_DIR"] = str(tmp_path / "artifacts")
    env["FLOWFORGE_AUTH_TOKEN"] = ENGINE_TOKEN
    env.pop("FLOWFORGE_DB_DRIVER", None)
    env.pop("FLOWFORGE_DB_DSN", None)
    env.update(overrides)
    return env


def _start_engine(
    tmp_path: Path, http_port: int, grpc_port: int, **overrides: str
) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [str(ENGINE_BIN)],
        env=_engine_env(tmp_path, http_port, grpc_port, **overrides),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def _wait_engine_healthy(http_url: str, timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{http_url}/healthz", timeout=0.5).status_code == 200:
                return
        except httpx.HTTPError:
            time.sleep(0.05)
    pytest.fail("Go engine did not become healthy in time")


def _stop_process(proc: subprocess.Popen[str], *, kill: bool = False) -> None:
    if proc.poll() is not None:
        return
    if kill:
        proc.kill()
    else:
        proc.terminate()
    try:
        proc.wait(timeout=3.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=3.0)


def _wait_workflow_status(
    client: FlowforgeClient, workflow_id: str, targets: tuple[str, ...], timeout_s: float = 20.0
) -> dict[str, object]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, object] = {}
    while time.monotonic() < deadline:
        last = client.get_workflow(workflow_id)
        if str(last.get("status")) in targets:
            return last
        time.sleep(0.05)
    pytest.fail(f"workflow {workflow_id} did not reach {targets}; last state: {last}")
    return last  # pragma: no cover - pytest.fail raises


def _worker_subprocess_env(extra_pythonpath: str = "") -> dict[str, str]:
    env = os.environ.copy()
    env["FLOWFORGE_AUTH_TOKEN"] = ENGINE_TOKEN
    sdk_src = str(REPO_ROOT / "sdk" / "python" / "src")
    parts = [p for p in (extra_pythonpath, sdk_src, env.get("PYTHONPATH", "")) if p]
    env["PYTHONPATH"] = ":".join(parts)
    return env


def _start_worker_subprocess(grpc_port: int, extra_pythonpath: str = "") -> subprocess.Popen[str]:
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "flowforge.cli",
            "worker",
            "--coordinator",
            f"127.0.0.1:{grpc_port}",
            "--cpus",
            "2",
        ],
        env=_worker_subprocess_env(extra_pythonpath),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


@pytest.mark.skipif(
    not ENGINE_BIN.exists(), reason="bin/flowforge-engine not built; run make build"
)
def test_distributed_engine_worker_e2e(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    task_mod = tmp_path / "e2e_tasks.py"
    task_mod.write_text(
        "\n".join(
            [
                "from flowforge import task",
                "",
                "@task(cache=True)",
                "def price_asset(symbol: str) -> dict[str, float | str]:",
                '    print(f"pricing {symbol}")',
                '    return {"symbol": symbol, "fair_value": 102.5}',
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    http_port = _free_port()
    grpc_port = _free_port()
    env = os.environ.copy()
    env["FLOWFORGE_HTTP_ADDR"] = f"127.0.0.1:{http_port}"
    env["FLOWFORGE_GRPC_ADDR"] = f"127.0.0.1:{grpc_port}"
    env["FLOWFORGE_ARTIFACT_DIR"] = str(tmp_path / "artifacts")
    env["FLOWFORGE_AUTH_TOKEN"] = "e2e-secret-token"

    proc = subprocess.Popen(
        [str(ENGINE_BIN)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    worker: FlowforgeWorker | None = None
    worker_thread: threading.Thread | None = None

    try:
        http_url = f"http://127.0.0.1:{http_port}"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            try:
                r = httpx.get(f"{http_url}/healthz", timeout=0.5)
                if r.status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.05)
        else:
            pytest.fail("Go engine did not become healthy in time")

        worker = FlowforgeWorker(
            coordinator_addr=f"127.0.0.1:{grpc_port}",
            cpu_cores=2,
            auth_token="e2e-secret-token",
        )
        worker_thread = threading.Thread(target=worker.run_forever, daemon=True)
        worker_thread.start()

        import importlib

        sys.modules.pop("e2e_tasks", None)
        mod = importlib.import_module("e2e_tasks")

        @workflow(name="e2e_quant_wf")
        def quant_wf(symbol: str = "BTC-USDT") -> dict[str, float | str]:
            return mod.price_asset(symbol)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url,
            coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
            auth_token="e2e-secret-token",
        )
        with FlowforgeClient(cfg) as client:
            spec1 = quant_wf.compile(symbol="BTC-USDT")
            sub1 = client.submit_workflow(spec1)
            wf1_id = sub1["workflow_id"]

            for _ in range(100):
                st1 = client.get_workflow(wf1_id)
                if st1["status"] in ("COMPLETED", "FAILED"):
                    break
                time.sleep(0.05)
            assert st1["status"] == "COMPLETED"

            logs_resp = client.get_logs(wf1_id)
            lines = [entry["line"] for entry in logs_resp["logs"]]
            assert any("pricing BTC-USDT" in line for line in lines)

            # Second identical run should hit Coordinator Merkle cache
            spec2 = quant_wf.compile(symbol="BTC-USDT")
            spec2 = spec2.model_copy(update={"workflow_id": f"{spec1.workflow_id}_cached"})
            sub2 = client.submit_workflow(spec2)
            wf2_id = sub2["workflow_id"]

            for _ in range(100):
                st2 = client.get_workflow(wf2_id)
                if st2["status"] in ("COMPLETED", "FAILED"):
                    break
                time.sleep(0.05)
            assert st2["status"] == "COMPLETED"

            stats = client.get_cache_stats()
            assert stats["hits"] >= 1
    finally:
        if worker is not None:
            worker.stop()
        if worker_thread is not None:
            worker_thread.join(timeout=2.0)
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.mark.skipif(
    not ENGINE_BIN.exists(), reason="bin/flowforge-engine not built; run make build"
)
def test_multi_worker_preemption_failover(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    marker = tmp_path / "started.flag"
    task_mod = tmp_path / "failover_tasks.py"
    task_mod.write_text(
        "\n".join(
            [
                "import time",
                "from pathlib import Path",
                "from flowforge import task",
                "",
                "@task(cache=False)",
                "def long_pricing(flag_path: str) -> str:",
                "    p = Path(flag_path)",
                "    first_run = not p.exists()",
                "    p.write_text('started', encoding='utf-8')",
                "    if first_run:",
                "        time.sleep(2.0)",
                "    return 'settled'",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    http_port = _free_port()
    grpc_port = _free_port()
    env = os.environ.copy()
    env["FLOWFORGE_HTTP_ADDR"] = f"127.0.0.1:{http_port}"
    env["FLOWFORGE_GRPC_ADDR"] = f"127.0.0.1:{grpc_port}"
    env["FLOWFORGE_ARTIFACT_DIR"] = str(tmp_path / "artifacts")
    env["FLOWFORGE_AUTH_TOKEN"] = "e2e-secret-token"

    proc = subprocess.Popen(
        [str(ENGINE_BIN)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    w1: FlowforgeWorker | None = None
    w2: FlowforgeWorker | None = None
    t1: threading.Thread | None = None
    t2: threading.Thread | None = None

    try:
        http_url = f"http://127.0.0.1:{http_port}"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            try:
                if httpx.get(f"{http_url}/healthz", timeout=0.5).status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.05)
        else:
            pytest.fail("Go engine did not become healthy in time")

        w1 = FlowforgeWorker(
            coordinator_addr=f"127.0.0.1:{grpc_port}",
            worker_id="w1",
            cpu_cores=2,
            auth_token="e2e-secret-token",
        )
        t1 = threading.Thread(target=w1.run_forever, daemon=True)
        t1.start()

        import importlib

        sys.modules.pop("failover_tasks", None)
        mod = importlib.import_module("failover_tasks")

        @workflow(name="failover_wf")
        def wf(flag_path: str = str(marker)) -> str:
            return mod.long_pricing(flag_path)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url,
            coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
            auth_token="e2e-secret-token",
        )
        with FlowforgeClient(cfg) as client:
            spec = wf.compile(flag_path=str(marker))
            wf_id = client.submit_workflow(spec)["workflow_id"]

            for _ in range(100):
                if marker.exists():
                    break
                time.sleep(0.05)
            assert marker.exists(), "worker 1 did not start task in time"

            # Start backup worker w2, then preempt w1 immediately.
            w2 = FlowforgeWorker(
                coordinator_addr=f"127.0.0.1:{grpc_port}",
                worker_id="w2",
                cpu_cores=2,
                auth_token="e2e-secret-token",
            )
            t2 = threading.Thread(target=w2.run_forever, daemon=True)
            t2.start()
            time.sleep(0.1)
            w1.preempt_and_stop()

            for _ in range(100):
                st = client.get_workflow(wf_id)
                if st["status"] in ("COMPLETED", "FAILED"):
                    break
                time.sleep(0.05)
            assert st["status"] == "COMPLETED"
    finally:
        for w in (w1, w2):
            if w is not None:
                w.stop()
        for t in (t1, t2):
            if t is not None:
                t.join(timeout=2.0)
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.mark.skipif(
    not ENGINE_BIN.exists(), reason="bin/flowforge-engine not built; run make build"
)
def test_trace_id_propagates_from_submit_to_logs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    task_mod = tmp_path / "trace_e2e_tasks.py"
    task_mod.write_text(
        "\n".join(
            [
                "from flowforge import task",
                "",
                "@task(cache=False)",
                "def traced_step(value: int) -> int:",
                '    print(f"traced step {value}")',
                "    return value + 1",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    http_port = _free_port()
    grpc_port = _free_port()
    env = os.environ.copy()
    env["FLOWFORGE_HTTP_ADDR"] = f"127.0.0.1:{http_port}"
    env["FLOWFORGE_GRPC_ADDR"] = f"127.0.0.1:{grpc_port}"
    env["FLOWFORGE_ARTIFACT_DIR"] = str(tmp_path / "artifacts")
    env["FLOWFORGE_AUTH_TOKEN"] = "e2e-secret-token"

    proc = subprocess.Popen(
        [str(ENGINE_BIN)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    worker: FlowforgeWorker | None = None
    worker_thread: threading.Thread | None = None

    try:
        http_url = f"http://127.0.0.1:{http_port}"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            try:
                if httpx.get(f"{http_url}/healthz", timeout=0.5).status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.05)
        else:
            pytest.fail("Go engine did not become healthy in time")

        worker = FlowforgeWorker(
            coordinator_addr=f"127.0.0.1:{grpc_port}",
            cpu_cores=2,
            auth_token="e2e-secret-token",
        )
        worker_thread = threading.Thread(target=worker.run_forever, daemon=True)
        worker_thread.start()

        import importlib

        sys.modules.pop("trace_e2e_tasks", None)
        mod = importlib.import_module("trace_e2e_tasks")

        @workflow(name="trace_wf")
        def trace_wf(value: int = 41) -> int:
            return mod.traced_step(value)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url,
            coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
            auth_token="e2e-secret-token",
        )
        trace_id = "e2e-trace-20261224"
        with FlowforgeClient(cfg) as client:
            spec = trace_wf.compile(value=41)
            sub = client.submit_workflow(spec, trace_id=trace_id)
            assert sub["trace_id"] == trace_id
            wf_id = sub["workflow_id"]

            status = ""
            for _ in range(100):
                status = str(client.get_workflow(wf_id)["status"])
                if status in ("COMPLETED", "FAILED"):
                    break
                time.sleep(0.05)
            assert status == "COMPLETED"
            assert client.get_workflow(wf_id)["trace_id"] == trace_id

            logs_resp = client.get_logs(wf_id)
            entries = logs_resp["logs"]
            assert entries, "expected streamed task logs"
            assert all(entry.get("trace_id") == trace_id for entry in entries)
            assert any("traced step 41" in entry["line"] for entry in entries)
    finally:
        if worker is not None:
            worker.stop()
        if worker_thread is not None:
            worker_thread.join(timeout=2.0)
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()


@pytest.mark.skipif(
    not ENGINE_BIN.exists(), reason="bin/flowforge-engine not built; run make build"
)
def test_worker_killed_mid_task_fails_over(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    marker = tmp_path / "kill_started.flag"
    task_mod = tmp_path / "kill_tasks.py"
    task_mod.write_text(
        "\n".join(
            [
                "import time",
                "from pathlib import Path",
                "from flowforge import task",
                "",
                "@task(cache=False, retries=1)",
                "def long_step(flag_path: str) -> str:",
                "    p = Path(flag_path)",
                "    first_run = not p.exists()",
                "    p.write_text('started', encoding='utf-8')",
                "    if first_run:",
                "        time.sleep(10.0)",
                "    return 'settled'",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    http_port = _free_port()
    grpc_port = _free_port()
    proc = _start_engine(tmp_path, http_port, grpc_port)
    worker_proc: subprocess.Popen[str] | None = None
    backup: FlowforgeWorker | None = None
    backup_thread: threading.Thread | None = None

    try:
        http_url = f"http://127.0.0.1:{http_port}"
        _wait_engine_healthy(http_url)

        worker_proc = _start_worker_subprocess(grpc_port, extra_pythonpath=str(tmp_path))

        import importlib

        sys.modules.pop("kill_tasks", None)
        mod = importlib.import_module("kill_tasks")

        @workflow(name="kill_wf")
        def kill_wf(flag_path: str = str(marker)) -> str:
            return mod.long_step(flag_path)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url,
            coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
            auth_token=ENGINE_TOKEN,
        )
        with FlowforgeClient(cfg) as client:
            wf_id = client.submit_workflow(kill_wf.compile(flag_path=str(marker)))["workflow_id"]

            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline and not marker.exists():
                time.sleep(0.05)
            assert marker.exists(), "killed worker never started the task"

            # Hard-kill the worker process mid-task (SIGKILL, no graceful preemption).
            worker_proc.kill()
            worker_proc.wait(timeout=5.0)
            worker_proc = None

            backup = FlowforgeWorker(
                coordinator_addr=f"127.0.0.1:{grpc_port}",
                worker_id="backup",
                cpu_cores=2,
                auth_token=ENGINE_TOKEN,
            )
            backup_thread = threading.Thread(target=backup.run_forever, daemon=True)
            backup_thread.start()

            final = _wait_workflow_status(client, wf_id, ("COMPLETED", "FAILED"))
            assert final["status"] == "COMPLETED", final
    finally:
        if worker_proc is not None:
            _stop_process(worker_proc, kill=True)
        if backup is not None:
            backup.stop()
        if backup_thread is not None:
            backup_thread.join(timeout=2.0)
        _stop_process(proc)


def _write_simple_task_module(tmp_path: Path, module_name: str, func_name: str) -> None:
    (tmp_path / f"{module_name}.py").write_text(
        "\n".join(
            [
                "from flowforge import task",
                "",
                "@task(cache=False, retries=1)",
                f"def {func_name}(value: int) -> int:",
                "    return value + 1",
            ]
        ),
        encoding="utf-8",
    )


@pytest.mark.skipif(
    not ENGINE_BIN.exists(), reason="bin/flowforge-engine not built; run make build"
)
def test_wal_restart_recovers_pending_workflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_simple_task_module(tmp_path, "wal_pending_tasks", "inc")
    monkeypatch.syspath_prepend(str(tmp_path))

    http_port = _free_port()
    grpc_port = _free_port()
    proc = _start_engine(tmp_path, http_port, grpc_port)
    worker: FlowforgeWorker | None = None
    worker_thread: threading.Thread | None = None

    try:
        http_url = f"http://127.0.0.1:{http_port}"
        _wait_engine_healthy(http_url)

        import importlib

        sys.modules.pop("wal_pending_tasks", None)
        mod = importlib.import_module("wal_pending_tasks")

        @workflow(name="wal_pending_wf")
        def wal_pending_wf(value: int = 41) -> int:
            return mod.inc(value)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url,
            coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
            auth_token=ENGINE_TOKEN,
        )
        with FlowforgeClient(cfg) as client:
            wf_id = client.submit_workflow(wal_pending_wf.compile(value=41))["workflow_id"]
            pending = client.get_workflow(wf_id)
            assert pending["status"] == "RUNNING", pending

            # Restart the coordinator from the on-disk WAL with the task
            # still pending (no worker has ever run it).
            _stop_process(proc, kill=True)
            proc = _start_engine(tmp_path, http_port, grpc_port)
            _wait_engine_healthy(http_url)

            worker = FlowforgeWorker(
                coordinator_addr=f"127.0.0.1:{grpc_port}",
                cpu_cores=2,
                auth_token=ENGINE_TOKEN,
            )
            worker_thread = threading.Thread(target=worker.run_forever, daemon=True)
            worker_thread.start()

            final = _wait_workflow_status(client, wf_id, ("COMPLETED", "FAILED"))
            assert final["status"] == "COMPLETED", final
    finally:
        if worker is not None:
            worker.stop()
        if worker_thread is not None:
            worker_thread.join(timeout=2.0)
        _stop_process(proc)


@pytest.mark.skipif(
    not ENGINE_BIN.exists(), reason="bin/flowforge-engine not built; run make build"
)
def test_wal_restart_recovers_running_workflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = tmp_path / "wal_running_started.flag"
    (tmp_path / "wal_running_tasks.py").write_text(
        "\n".join(
            [
                "import time",
                "from pathlib import Path",
                "from flowforge import task",
                "",
                "@task(cache=False, retries=1)",
                "def long_step(flag_path: str) -> str:",
                "    p = Path(flag_path)",
                "    first_run = not p.exists()",
                "    p.write_text('started', encoding='utf-8')",
                "    if first_run:",
                "        time.sleep(10.0)",
                "    return 'settled'",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    http_port = _free_port()
    grpc_port = _free_port()
    proc = _start_engine(tmp_path, http_port, grpc_port)
    worker_proc: subprocess.Popen[str] | None = None

    try:
        http_url = f"http://127.0.0.1:{http_port}"
        _wait_engine_healthy(http_url)
        worker_proc = _start_worker_subprocess(grpc_port, extra_pythonpath=str(tmp_path))

        import importlib

        sys.modules.pop("wal_running_tasks", None)
        mod = importlib.import_module("wal_running_tasks")

        @workflow(name="wal_running_wf")
        def wal_running_wf(flag_path: str = str(marker)) -> str:
            return mod.long_step(flag_path)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url,
            coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
            auth_token=ENGINE_TOKEN,
        )
        with FlowforgeClient(cfg) as client:
            wf_id = client.submit_workflow(wal_running_wf.compile(flag_path=str(marker)))[
                "workflow_id"
            ]
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline and not marker.exists():
                time.sleep(0.05)
            assert marker.exists(), "worker never started the long task"

            # Crash both processes mid-task, then restart the coordinator
            # from WAL and a fresh worker: the task must run to completion.
            _stop_process(proc, kill=True)
            proc = _start_engine(tmp_path, http_port, grpc_port)
            _stop_process(worker_proc, kill=True)
            worker_proc = None
            _wait_engine_healthy(http_url)
            worker_proc = _start_worker_subprocess(grpc_port, extra_pythonpath=str(tmp_path))

            final = _wait_workflow_status(client, wf_id, ("COMPLETED", "FAILED"), timeout_s=30.0)
            assert final["status"] == "COMPLETED", final
    finally:
        if worker_proc is not None:
            _stop_process(worker_proc, kill=True)
        _stop_process(proc)


@pytest.mark.skipif(
    not ENGINE_BIN.exists(), reason="bin/flowforge-engine not built; run make build"
)
@pytest.mark.skipif(
    not os.environ.get("FLOWFORGE_TEST_POSTGRES_DSN"),
    reason="FLOWFORGE_TEST_POSTGRES_DSN not set; PostgreSQL restart drill skipped",
)
def test_postgres_restart_recovers_pending_workflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dsn = os.environ["FLOWFORGE_TEST_POSTGRES_DSN"]
    _write_simple_task_module(tmp_path, "pg_pending_tasks", "inc")
    monkeypatch.syspath_prepend(str(tmp_path))

    http_port = _free_port()
    grpc_port = _free_port()
    overrides = {"FLOWFORGE_DB_DRIVER": "postgres", "FLOWFORGE_DB_DSN": dsn}
    proc = _start_engine(tmp_path, http_port, grpc_port, **overrides)
    worker: FlowforgeWorker | None = None
    worker_thread: threading.Thread | None = None

    try:
        http_url = f"http://127.0.0.1:{http_port}"
        _wait_engine_healthy(http_url)

        import importlib

        sys.modules.pop("pg_pending_tasks", None)
        mod = importlib.import_module("pg_pending_tasks")

        @workflow(name="pg_pending_wf")
        def pg_pending_wf(value: int = 41) -> int:
            return mod.inc(value)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url,
            coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
            auth_token=ENGINE_TOKEN,
        )
        with FlowforgeClient(cfg) as client:
            wf_id = client.submit_workflow(pg_pending_wf.compile(value=41))["workflow_id"]
            assert client.get_workflow(wf_id)["status"] == "RUNNING"

            _stop_process(proc, kill=True)
            proc = _start_engine(tmp_path, http_port, grpc_port, **overrides)
            _wait_engine_healthy(http_url)

            worker = FlowforgeWorker(
                coordinator_addr=f"127.0.0.1:{grpc_port}",
                cpu_cores=2,
                auth_token=ENGINE_TOKEN,
            )
            worker_thread = threading.Thread(target=worker.run_forever, daemon=True)
            worker_thread.start()

            final = _wait_workflow_status(client, wf_id, ("COMPLETED", "FAILED"))
            assert final["status"] == "COMPLETED", final
    finally:
        if worker is not None:
            worker.stop()
        if worker_thread is not None:
            worker_thread.join(timeout=2.0)
        _stop_process(proc)


@pytest.mark.skipif(
    not ENGINE_BIN.exists(), reason="bin/flowforge-engine not built; run make build"
)
def test_terminal_workflow_stays_terminal_after_wal_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_simple_task_module(tmp_path, "wal_terminal_tasks", "inc")
    monkeypatch.syspath_prepend(str(tmp_path))

    http_port = _free_port()
    grpc_port = _free_port()
    proc = _start_engine(tmp_path, http_port, grpc_port)
    worker: FlowforgeWorker | None = None
    worker_thread: threading.Thread | None = None

    try:
        http_url = f"http://127.0.0.1:{http_port}"
        _wait_engine_healthy(http_url)

        worker = FlowforgeWorker(
            coordinator_addr=f"127.0.0.1:{grpc_port}",
            cpu_cores=2,
            auth_token=ENGINE_TOKEN,
        )
        worker_thread = threading.Thread(target=worker.run_forever, daemon=True)
        worker_thread.start()

        import importlib

        sys.modules.pop("wal_terminal_tasks", None)
        mod = importlib.import_module("wal_terminal_tasks")

        @workflow(name="wal_terminal_wf")
        def wal_terminal_wf(value: int = 41) -> int:
            return mod.inc(value)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url,
            coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
            auth_token=ENGINE_TOKEN,
        )
        with FlowforgeClient(cfg) as client:
            wf_id = client.submit_workflow(wal_terminal_wf.compile(value=41))["workflow_id"]
            final = _wait_workflow_status(client, wf_id, ("COMPLETED", "FAILED"))
            assert final["status"] == "COMPLETED", final

            _stop_process(proc, kill=True)
            proc = _start_engine(tmp_path, http_port, grpc_port)
            _wait_engine_healthy(http_url)

            after = client.get_workflow(wf_id)
            assert after["status"] == "COMPLETED", after
            tasks = after.get("tasks") or []
            assert tasks and tasks[0].get("status") == "COMPLETED", after
    finally:
        if worker is not None:
            worker.stop()
        if worker_thread is not None:
            worker_thread.join(timeout=2.0)
        _stop_process(proc)


@pytest.mark.skipif(
    not ENGINE_BIN.exists(), reason="bin/flowforge-engine not built; run make build"
)
def test_cancel_running_task(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    marker = tmp_path / "cancel_started.flag"
    (tmp_path / "cancel_tasks.py").write_text(
        "\n".join(
            [
                "import time",
                "from pathlib import Path",
                "from flowforge import task",
                "",
                "@task(cache=False, retries=1)",
                "def long_step(flag_path: str) -> str:",
                "    Path(flag_path).write_text('started', encoding='utf-8')",
                "    time.sleep(3.0)",
                "    return 'settled'",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    http_port = _free_port()
    grpc_port = _free_port()
    proc = _start_engine(tmp_path, http_port, grpc_port)
    worker: FlowforgeWorker | None = None
    worker_thread: threading.Thread | None = None

    try:
        http_url = f"http://127.0.0.1:{http_port}"
        _wait_engine_healthy(http_url)

        worker = FlowforgeWorker(
            coordinator_addr=f"127.0.0.1:{grpc_port}",
            cpu_cores=2,
            auth_token=ENGINE_TOKEN,
        )
        worker_thread = threading.Thread(target=worker.run_forever, daemon=True)
        worker_thread.start()

        import importlib

        sys.modules.pop("cancel_tasks", None)
        mod = importlib.import_module("cancel_tasks")

        @workflow(name="cancel_wf")
        def cancel_wf(flag_path: str = str(marker)) -> str:
            return mod.long_step(flag_path)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url,
            coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
            auth_token=ENGINE_TOKEN,
        )
        with FlowforgeClient(cfg) as client:
            wf_id = client.submit_workflow(cancel_wf.compile(flag_path=str(marker)))["workflow_id"]
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline and not marker.exists():
                time.sleep(0.05)
            assert marker.exists(), "worker never started the long task"

            resp = client.cancel_workflow(wf_id)
            assert resp["status"] == "CANCELLED", resp

            final = _wait_workflow_status(client, wf_id, ("CANCELLED", "FAILED", "COMPLETED"))
            assert final["status"] == "CANCELLED", final
    finally:
        if worker is not None:
            worker.stop()
        if worker_thread is not None:
            worker_thread.join(timeout=2.0)
        _stop_process(proc)
