"""Flowforge 50-task micro-latency benchmark workflow."""

from __future__ import annotations

import argparse
import json
import math
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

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


def _percentile(values: list[float], pct: float) -> float:
    """Compute nearest-rank percentile for a non-empty list of floats."""
    if not values:
        raise ValueError("values must not be empty")
    ordered = sorted(values)
    rank = max(1, math.ceil((pct / 100.0) * len(ordered)))
    return round(ordered[min(rank - 1, len(ordered) - 1)], 2)


def _summarize(values: list[float]) -> dict[str, float]:
    return {
        "min": round(min(values), 2),
        "p50": _percentile(values, 50.0),
        "p95": _percentile(values, 95.0),
        "p99": _percentile(values, 99.0),
        "max": round(max(values), 2),
    }


def _read_rss_mb(pid: int) -> float | None:
    """Read resident set size (VmRSS) in MiB from /proc/<pid>/status on Linux."""
    status_path = Path(f"/proc/{pid}/status")
    if not status_path.exists():
        return None
    for line in status_path.read_text(encoding="utf-8").splitlines():
        if line.startswith("VmRSS:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                return round(int(parts[1]) / 1024.0, 2)
    return None


def _run_self_test() -> None:
    assert _percentile([10.0, 20.0, 30.0, 40.0, 50.0], 50.0) == 30.0
    assert _percentile([10.0, 20.0, 30.0, 40.0, 50.0], 99.0) == 50.0
    summary = _summarize([5.0, 1.0, 3.0])
    assert summary == {"min": 1.0, "p50": 3.0, "p95": 5.0, "p99": 5.0, "max": 5.0}


def run_distributed_benchmark(engine_bin: Path, iterations: int = 10) -> dict[str, Any]:
    if iterations < 1:
        raise ValueError("iterations must be >= 1")

    http_port = _free_port()
    grpc_port = _free_port()

    with tempfile.TemporaryDirectory(prefix="flowforge_bench_") as tmp_dir:
        auth_token = "bench-local-token"
        env = os.environ.copy()
        env["FLOWFORGE_HTTP_ADDR"] = f"127.0.0.1:{http_port}"
        env["FLOWFORGE_GRPC_ADDR"] = f"127.0.0.1:{grpc_port}"
        env["FLOWFORGE_ARTIFACT_DIR"] = tmp_dir
        env["FLOWFORGE_WAL_PATH"] = str(Path(tmp_dir) / "flowforge.wal")
        env["FLOWFORGE_AUTH_TOKEN"] = auth_token
        env.pop("FLOWFORGE_ALLOW_UNAUTHENTICATED_LOCAL", None)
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
            auth_token=auth_token,
        )
        wt = threading.Thread(target=worker.run_forever, daemon=True)
        try:
            http_url = f"http://127.0.0.1:{http_port}"
            auth_headers = {"Authorization": f"Bearer {auth_token}"}
            import httpx

            ready = False
            for _ in range(100):
                try:
                    if httpx.get(f"{http_url}/healthz", timeout=0.5).status_code == 200:
                        ready = True
                        break
                except httpx.HTTPError:
                    time.sleep(0.05)
            if not ready:
                raise RuntimeError("flowforge-engine failed to become healthy")

            wt.start()
            time.sleep(0.1)

            cold_samples: list[float] = []
            cached_samples: list[float] = []
            rss_samples: list[float] = []

            cfg = FlowforgeConfig(
                coordinator_http_url=http_url,
                coordinator_grpc_addr=f"127.0.0.1:{grpc_port}",
                auth_token=auth_token,
            )
            with FlowforgeClient(cfg) as client:
                for idx in range(iterations):
                    # Reset Merkle cache before each cold run so iterations stay independent.
                    clear_resp = httpx.post(
                        f"{http_url}/v1/cache/clear",
                        headers=auth_headers,
                        timeout=2.0,
                    )
                    clear_resp.raise_for_status()

                    t0 = time.perf_counter()
                    wf1 = f"bench_50_cold_{idx}_{int(t0 * 1000)}"
                    client.submit_workflow(build_50_task_distributed_spec(wf1))
                    while True:
                        st = client.get_workflow(wf1)
                        if st["status"] in ("COMPLETED", "FAILED"):
                            if st["status"] == "FAILED":
                                raise RuntimeError(f"cold benchmark workflow failed: {wf1}")
                            break
                        if time.perf_counter() - t0 > 30.0:
                            raise TimeoutError(f"cold benchmark timed out: {wf1}")
                        time.sleep(0.002)
                    cold_samples.append((time.perf_counter() - t0) * 1000.0)

                    t1 = time.perf_counter()
                    wf2 = f"bench_50_cached_{idx}_{int(t1 * 1000)}"
                    client.submit_workflow(build_50_task_distributed_spec(wf2))
                    while True:
                        st2 = client.get_workflow(wf2)
                        if st2["status"] in ("COMPLETED", "FAILED"):
                            if st2["status"] == "FAILED":
                                raise RuntimeError(f"cached benchmark workflow failed: {wf2}")
                            break
                        if time.perf_counter() - t1 > 30.0:
                            raise TimeoutError(f"cached benchmark timed out: {wf2}")
                        time.sleep(0.001)
                    cached_samples.append((time.perf_counter() - t1) * 1000.0)

                    rss_mb = _read_rss_mb(proc.pid)
                    if rss_mb is not None:
                        rss_samples.append(rss_mb)

            cold_stats = _summarize(cold_samples)
            cached_stats = _summarize(cached_samples)
            speedup = round(cold_stats["p50"] / cached_stats["p50"], 2) if cached_stats["p50"] > 0 else 0.0

            return {
                "iterations": iterations,
                "cold_50_tasks_ms": cold_stats,
                "cached_50_tasks_ms": cached_stats,
                "speedup_p50_x": speedup,
                "control_plane_rss_mb": {
                    "max": max(rss_samples) if rss_samples else None,
                    "final": rss_samples[-1] if rss_samples else None,
                },
            }
        finally:
            worker.stop()
            if wt.is_alive():
                wt.join(timeout=2.0)
            proc.terminate()
            proc.wait(timeout=3.0)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Flowforge 50-task micro-latency benchmark.")
    parser.add_argument("--iterations", type=int, default=10, help="Number of cold/warm benchmark pairs.")
    parser.add_argument("--self-test", action="store_true", help="Run percentile helper assertions and exit.")
    args = parser.parse_args(argv)

    if args.self_test:
        _run_self_test()
        return 0

    repo_root = Path(__file__).resolve().parents[2]
    engine_bin = repo_root / "bin" / "flowforge-engine"
    if not engine_bin.exists():
        print("bin/flowforge-engine not found; run make build first", file=sys.stderr)
        return 1
    metrics = run_distributed_benchmark(engine_bin, iterations=args.iterations)
    print(json.dumps(metrics, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
