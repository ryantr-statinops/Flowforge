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
    env.pop("FLOWFORGE_AUTH_TOKEN", None)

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

        worker = FlowforgeWorker(coordinator_addr=f"127.0.0.1:{grpc_port}", cpu_cores=2)
        worker_thread = threading.Thread(target=worker.run_forever, daemon=True)
        worker_thread.start()

        import importlib

        sys.modules.pop("e2e_tasks", None)
        mod = importlib.import_module("e2e_tasks")

        @workflow(name="e2e_quant_wf")
        def quant_wf(symbol: str = "BTC-USDT") -> dict[str, float | str]:
            return mod.price_asset(symbol)  # type: ignore[no-any-return]

        cfg = FlowforgeConfig(
            coordinator_http_url=http_url, coordinator_grpc_addr=f"127.0.0.1:{grpc_port}"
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
