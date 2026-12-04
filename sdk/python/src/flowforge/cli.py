"""Command-line interface for running, submitting, and inspecting Flowforge workflows."""

from __future__ import annotations

import argparse
import importlib
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from typing import Any

from flowforge.client import FlowforgeClient
from flowforge.decorators import WorkflowWrapper
from flowforge.finance import Partition
from flowforge.worker import FlowforgeWorker
from flowforge.worker.sandbox import run_in_subprocess


def _load_workflow(target: str) -> WorkflowWrapper[..., Any]:
    if ":" not in target:
        raise ValueError(f"Expected '<module>:<workflow_name>', got '{target}'")
    module_name, attr_name = target.split(":", 1)
    module = importlib.import_module(module_name)
    wf = getattr(module, attr_name)
    if not isinstance(wf, WorkflowWrapper):
        raise TypeError(f"'{target}' is not a @workflow-decorated callable")
    return wf


def _date_range(start_str: str, end_str: str) -> list[str]:
    start = date.fromisoformat(start_str)
    end = date.fromisoformat(end_str)
    if end < start:
        raise ValueError(f"--end ({end_str}) must be on or after --start ({start_str})")
    dates: list[str] = []
    cur = start
    while cur <= end:
        dates.append(cur.isoformat())
        cur += timedelta(days=1)
    return dates


def _run_backfill(
    wf: WorkflowWrapper[..., Any],
    dates: list[str],
    *,
    parallel: int,
    local: bool,
) -> dict[str, Any]:
    partition_keys = [Partition(business_date=d).key() for d in dates]
    if local:

        def _exec_local(pkey: str) -> dict[str, Any]:
            res = wf.run(partition_key=pkey)
            return {"partition_key": pkey, "status": "COMPLETED", "result": res}

        if parallel > 1:
            with ThreadPoolExecutor(max_workers=parallel) as pool:
                runs = list(pool.map(_exec_local, partition_keys))
        else:
            runs = [_exec_local(pk) for pk in partition_keys]
        return {"mode": "local", "total_partitions": len(runs), "runs": runs}

    with FlowforgeClient() as client:
        runs = []
        for pkey in partition_keys:
            spec = wf.compile(partition_key=pkey)
            resp = client.submit_workflow(spec)
            runs.append({"partition_key": pkey, **resp})
    return {"mode": "remote", "total_partitions": len(runs), "runs": runs}


def _select_replay_task(tasks: list[dict[str, Any]], task_id: str | None) -> dict[str, Any]:
    if not tasks:
        raise ValueError("Workflow lineage contains no tasks to replay")
    if task_id is not None:
        for t in tasks:
            if t.get("task_id") == task_id:
                return t
        raise ValueError(f"Task '{task_id}' not found in workflow lineage")
    for t in tasks:
        if t.get("status") == "FAILED":
            return t
    return tasks[0]


def main(argv: list[str] | None = None) -> int:
    """Entrypoint for the `flowforge` CLI."""
    parser = argparse.ArgumentParser(prog="flowforge", description="Flowforge OSS CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", help="Run a workflow locally in-process")
    run_p.add_argument("target", help="Workflow target in '<module>:<attr>' format")
    run_p.add_argument("--partition", default=None, help="Optional partition key")

    sub_p = sub.add_parser("submit", help="Compile and submit a workflow to Coordinator")
    sub_p.add_argument("target", help="Workflow target in '<module>:<attr>' format")
    sub_p.add_argument("--partition", default=None, help="Optional partition key")

    bf_p = sub.add_parser("backfill", help="Execute or submit a workflow across a date range")
    bf_p.add_argument("target", help="Workflow target in '<module>:<attr>' format")
    bf_p.add_argument("--start", required=True, help="Start business_date (YYYY-MM-DD)")
    bf_p.add_argument("--end", required=True, help="End business_date (YYYY-MM-DD)")
    bf_p.add_argument("--parallel", type=int, default=1, help="Parallel workers for local backfill")
    bf_p.add_argument("--local", action="store_true", help="Run partitions locally in-process")

    st_p = sub.add_parser("status", help="Inspect workflow execution status")
    st_p.add_argument("workflow_id", help="Workflow run ID")

    lin_p = sub.add_parser("lineage", help="Export Merkle artifact lineage")
    lin_p.add_argument("workflow_id", help="Workflow run ID")

    rep_p = sub.add_parser("replay", help="Inspect lineage or replay a task locally")
    rep_p.add_argument("workflow_id", help="Workflow run ID")
    rep_p.add_argument("--task", default=None, help="Specific task_id to replay")
    rep_p.add_argument(
        "--inspect", action="store_true", help="Only print provenance without executing"
    )

    log_p = sub.add_parser("logs", help="Fetch captured workflow task logs")
    log_p.add_argument("workflow_id", help="Workflow run ID")

    can_p = sub.add_parser("cancel", help="Cancel a running workflow")
    can_p.add_argument("workflow_id", help="Workflow run ID")

    cache_p = sub.add_parser("cache", help="Inspect or clear Coordinator Merkle cache")
    cache_p.add_argument("action", choices=["stats", "clear"], help="Cache action")

    wrk_p = sub.add_parser("worker", help="Start a distributed Python gRPC worker")
    wrk_p.add_argument("--coordinator", default="localhost:9090", help="Coordinator gRPC address")
    wrk_p.add_argument("--cpus", type=int, default=None, help="Advertised CPU cores")

    args = parser.parse_args(argv)

    if args.command == "run":
        wf = _load_workflow(args.target)
        kwargs: dict[str, Any] = {}
        if args.partition is not None:
            kwargs["partition_key"] = args.partition
        output = wf.run(**kwargs)
        print(json.dumps({"status": "COMPLETED", "result": output}, default=str))
        return 0

    if args.command == "backfill":
        wf = _load_workflow(args.target)
        dates = _date_range(args.start, args.end)
        summary = _run_backfill(wf, dates, parallel=args.parallel, local=args.local)
        print(json.dumps(summary, indent=2, default=str))
        return 0

    if args.command == "worker":
        worker = FlowforgeWorker(coordinator_addr=args.coordinator, cpu_cores=args.cpus)
        worker.run_forever()
        return 0

    with FlowforgeClient() as client:
        if args.command == "submit":
            wf = _load_workflow(args.target)
            kwargs = {"partition_key": args.partition} if args.partition is not None else {}
            spec = wf.compile(**kwargs)
            res = client.submit_workflow(spec)
        elif args.command == "status":
            res = client.get_workflow(args.workflow_id)
        elif args.command == "lineage":
            res = client.get_lineage(args.workflow_id)
        elif args.command == "replay":
            lineage = client.get_lineage(args.workflow_id)
            if args.inspect:
                res = lineage
            else:
                tasks: list[dict[str, Any]] = list(lineage.get("tasks") or [])
                target_task = _select_replay_task(tasks, args.task)
                entrypoint = str(target_task.get("entrypoint", ""))
                if not entrypoint:
                    raise ValueError(
                        f"Task '{target_task.get('task_id')}' has no recorded entrypoint"
                    )
                params_json = json.dumps(target_task.get("params") or {})
                sb = run_in_subprocess(entrypoint, params_json)
                res = {
                    "workflow_id": args.workflow_id,
                    "task_id": target_task.get("task_id"),
                    "ok": sb.ok,
                    "output_artifacts": sb.output_artifacts,
                    "stdout": sb.stdout,
                    "stderr": sb.stderr,
                    "error_message": sb.error_message,
                }
                print(json.dumps(res, indent=2, default=str))
                return 0 if sb.ok else 1
        elif args.command == "logs":
            res = client.get_logs(args.workflow_id)
        elif args.command == "cancel":
            res = client.cancel_workflow(args.workflow_id)
        elif args.command == "cache":
            res = client.get_cache_stats() if args.action == "stats" else client.clear_cache()
        else:
            parser.print_help()
            return 1

    print(json.dumps(res, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
