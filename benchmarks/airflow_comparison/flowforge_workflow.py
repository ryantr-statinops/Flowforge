"""Flowforge 50-task micro-latency benchmark workflow."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

from flowforge import FlowforgeConfig, task, workflow
from flowforge.client import FlowforgeClient
from flowforge.models import CachePolicy, TaskSpec, WorkflowMetadata, WorkflowSpec
from flowforge.worker import FlowforgeWorker


@task(cache=True)
def micro_step(step_index: int) -> int:
    """Minimal quant tick step (no artificial sleep)."""
    return step_index + 1


@workflow(name="benchmark_50_linear_local")
def benchmark_50_local() -> int:
    acc = micro_step(0)
    for idx in range(1, 50):
        acc = micro_step(idx)
    return acc


def build_50_task_distributed_spec(workflow_id: str) -> WorkflowSpec:
    tasks: list[TaskSpec] = []
    for idx in range(50):
        deps = [f"step_{idx - 1}"] if idx > 0 else []
        tasks.append(
            TaskSpec(
                task_id=f"step_{idx}",
                entrypoint="flowforge_workflow:micro_step",
                params={"step_index": idx},
                dependencies=deps,
                ast_hash="bench_micro_step_v1",
                cache_policy=CachePolicy(enabled=True),
            )
        )
    return WorkflowSpec(
        workflow_id=workflow_id,
        name="benchmark_50_distributed",
        version="1.0.0",
        metadata=WorkflowMetadata(owner="benchmark"),
        tasks=tasks,
    )


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def run_distributed_benchmark(engine_bin: Path) -> dict[str, float]:
    http_port = _free_port()
    grpc_port = _free_port()
    env = os.environ.copy()
    env["FLOWFORGE_HTTP_ADDR"] = f"127.0.0.1:{http_port}"
    env["FLOWFORGE_GRPC_ADDR"] = f"127.0.0.1:{grpc_port}"
    env["FLOWFORGE_ARTIFACT_DIR"] = "/tmp/flowforge_bench_artifacts"
    env.pop("FLOWFORGE_AUTH_TOKEN", None)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parent)

    proc = subprocess.Popen(
        [str(engine_bin)],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    worker = FlowforgeWorker(
        coordinator_addr=f"127.0.0.1:{grpc_port}",
        cpu_cores=4,
        isolate_subprocess=False,
    )
    wt = threading.Thread(target=worker.run_forever, daemon=True)
    try:
        http_url = f"http://127.0.0.1:{http_port}"
        import httpx

        for _ in range(100):
            try:
                if httpx.get(f"{http_url}/healthz", timeout=0.5).status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.05)

        wt.start()
        time.sleep(0.1)

        cfg = FlowforgeConfig(coordinator_http_url=http_url, coordinator_grpc_addr=f"127.0.0.1:{grpc_port}")
        with FlowforgeClient(cfg) as client:
            t0 = time.perf_counter()
            wf1 = f"bench_50_cold_{int(t0 * 1000)}"
            client.submit_workflow(build_50_task_distributed_spec(wf1))
            while True:
                st = client.get_workflow(wf1)
                if st["status"] in ("COMPLETED", "FAILED"):
                    break
                time.sleep(0.005)
            cold_ms = (time.perf_counter() - t0) * 1000.0

            t1 = time.perf_counter()
            wf2 = f"bench_50_cached_{int(t1 * 1000)}"
            client.submit_workflow(build_50_task_distributed_spec(wf2))
            while True:
                st2 = client.get_workflow(wf2)
                if st2["status"] in ("COMPLETED", "FAILED"):
                    break
                time.sleep(0.002)
            cached_ms = (time.perf_counter() - t1) * 1000.0

        return {"cold_50_tasks_ms": round(cold_ms, 2), "cached_50_tasks_ms": round(cached_ms, 2)}
    finally:
        worker.stop()
        wt.join(timeout=2.0)
        proc.terminate()
        proc.wait(timeout=3.0)


if __name__ == "__main__":
    repo_root = Path(__file__).resolve().parents[2]
    engine_bin = repo_root / "bin" / "flowforge-engine"
    if not engine_bin.exists():
        print("bin/flowforge-engine not found; run make build first", file=sys.stderr)
        sys.exit(1)
    metrics = run_distributed_benchmark(engine_bin)
    print(json.dumps(metrics, indent=2))
