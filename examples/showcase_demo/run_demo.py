"""Five-minute showcase demo for the Flowforge local runner.

Exercises cold and warm runs, partial invalidation, partition backfill,
retry and timeout policies, a failing quality gate, SLA checks, and
Merkle lineage export against one LocalRunner.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any

from flowforge import Partition
from flowforge.exceptions import QualityGateError, TaskTimeoutError
from flowforge.runner.local import LocalRunner

from pipeline import btc_research_pipeline

DATA_PATH = Path(__file__).resolve().parent / "data" / "btc_usd_daily_2024.csv"
ARTIFACT_DIR = Path(__file__).resolve().parents[2] / ".demo"
EVIDENCE_DIR = Path(__file__).resolve().parent / "evidence"


def run_once(runner: LocalRunner, **params: Any) -> tuple[dict[str, Any], float, list[str]]:
    """Trace and execute the workflow, returning terminal result, elapsed ms, and cache hits."""
    spec, nodes, terminal_task = btc_research_pipeline.trace(path=str(DATA_PATH), **params)
    started = time.perf_counter()
    results = runner.execute(spec, nodes)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    if terminal_task is None:
        raise RuntimeError("workflow has no terminal task")
    return results[terminal_task], elapsed_ms, sorted(runner.last_cache_hits)


def describe(result: dict[str, Any]) -> str:
    metrics = result["metrics"]
    quality = result["quality"]
    return (
        f"return={metrics['total_return'] * 100:.2f}% "
        f"sharpe={metrics['sharpe']} "
        f"drawdown={metrics['max_drawdown'] * 100:.2f}% "
        f"trades={metrics['trades']:.0f} "
        f"rows={quality['rows']} null_rate={quality['null_rate']}"
    )


def build_lineage(runner: LocalRunner) -> dict[str, Any]:
    """Snapshot the Merkle hashes of the last local execution."""
    spec, _, _ = btc_research_pipeline.trace(path=str(DATA_PATH))
    return {
        "workflow": spec.name,
        "partition_key": spec.metadata.partition_key,
        "tasks": [
            {
                "task_id": task.task_id,
                "dependencies": task.dependencies,
                "merkle_hash": runner.last_merkle_hashes.get(task.task_id, ""),
            }
            for task in spec.tasks
        ],
    }


def render_text(lineage: dict[str, Any]) -> str:
    lines = ["Merkle lineage"]
    for task in lineage["tasks"]:
        short_hash = task["merkle_hash"][:12] or "(not executed)"
        deps = f" <- {', '.join(task['dependencies'])}" if task["dependencies"] else ""
        lines.append(f"  {task['task_id']:<24} {short_hash}{deps}")
    return "\n".join(lines)


def render_dot(lineage: dict[str, Any]) -> str:
    lines = [f"digraph {lineage['workflow']} {{", "  rankdir=LR;", "  node [shape=box];"]
    for task in lineage["tasks"]:
        short_hash = task["merkle_hash"][:12] or "not-executed"
        lines.append(f'  "{task["task_id"]}" [label="{task["task_id"]}\\n{short_hash}"];')
    for task in lineage["tasks"]:
        for dependency in task["dependencies"]:
            lines.append(f'  "{dependency}" -> "{task["task_id"]}";')
    lines.append("}")
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the Flowforge showcase demo.")
    parser.add_argument(
        "--write-evidence",
        action="store_true",
        help="Write lineage evidence files under examples/showcase_demo/evidence.",
    )
    args = parser.parse_args()

    runner = LocalRunner(enable_cache=True)
    print("Flowforge showcase demo: BTC-USD daily research pipeline")
    print(f"dataset: {DATA_PATH.relative_to(DATA_PATH.parents[3])}")

    print("\n[1/7] Cold run (empty cache)")
    cold_result, cold_ms, cold_hits = run_once(runner)
    print(f"      cache hits: {len(cold_hits)}  elapsed: {cold_ms:.2f} ms")
    print(f"      metrics: {describe(cold_result)}")

    print("\n[2/7] Warm run (identical parameters)")
    warm_result, warm_ms, warm_hits = run_once(runner)
    speedup = cold_ms / warm_ms if warm_ms > 0 else 0.0
    print(f"      cache hits: {len(warm_hits)}  elapsed: {warm_ms:.2f} ms  speedup: {speedup:.1f}x")
    print(f"      metrics: {describe(warm_result)}  (quality gates always execute)")

    print("\n[3/7] Partial invalidation (short_window 10 -> 15)")
    _, partial_ms, partial_hits = run_once(runner, short_window=15)
    print(f"      cache hits: {sorted(partial_hits)}  elapsed: {partial_ms:.2f} ms")

    print("\n[4/7] Backfill three partitions")
    for day in ("2024-02-01", "2024-02-02", "2024-02-03"):
        key = Partition(business_date=day, ticker="BTC-USD").key()
        result, elapsed_ms, hits = run_once(runner, partition_key=key)
        print(f"      {key}: hits={len(hits)} elapsed={elapsed_ms:.2f} ms {describe(result)}")

    lineage = build_lineage(runner)
    ARTIFACT_DIR.mkdir(exist_ok=True)
    manifest = ARTIFACT_DIR / "lineage.json"
    manifest.write_text(json.dumps(lineage, indent=2) + "\n")
    if args.write_evidence:
        EVIDENCE_DIR.mkdir(exist_ok=True)
        (EVIDENCE_DIR / "lineage.json").write_text(json.dumps(lineage, indent=2) + "\n")
        (EVIDENCE_DIR / "lineage.dot").write_text(render_dot(lineage))
        (EVIDENCE_DIR / "lineage.txt").write_text(render_text(lineage) + "\n")

    print("\n[5/7] Retry and timeout policies")
    attempt_file = ARTIFACT_DIR / "attempts.txt"
    attempt_file.unlink(missing_ok=True)
    run_once(runner, retry_demo=True, attempt_file=str(attempt_file))
    print(f"      flaky task succeeded after {attempt_file.read_text()} attempts (retries=3)")
    try:
        run_once(runner, timeout_demo=True)
    except TaskTimeoutError as exc:
        print(f"      TaskTimeoutError: {exc}")

    print("\n[6/7] Quality gate failure (min_trades=100)")
    try:
        run_once(runner, min_trades=100)
    except QualityGateError as exc:
        print(f"      QualityGateError: {exc}")

    print("\n[7/7] SLA check")
    for sla in (1.0, 0.0001):
        spec, nodes, _ = btc_research_pipeline.trace(path=str(DATA_PATH), sla_seconds=sla)
        started = time.perf_counter()
        runner.execute(spec, nodes)
        elapsed_ms = (time.perf_counter() - started) * 1000
        verdict = "PASS" if elapsed_ms / 1000 <= sla else "BREACH"
        print(f"      target={sla * 1000:.2f} ms elapsed={elapsed_ms:.2f} ms -> {verdict}")

    print("\n" + render_text(lineage))
    print(f"\nlineage manifest: {manifest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
