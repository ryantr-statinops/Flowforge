"""Unit tests for Flowforge CLI commands."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest

from flowforge import task, workflow
from flowforge.cli import main


def test_cli_backfill_local(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    mod_file = tmp_path / "sample_wf.py"
    mod_file.write_text(
        "\n".join(
            [
                "from flowforge import task, workflow",
                "",
                "@task()",
                "def echo_partition(partition_key: str) -> str:",
                "    return partition_key",
                "",
                "@workflow(name='bf_test')",
                "def bf_wf(partition_key: str = 'default') -> str:",
                "    return echo_partition(partition_key)",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    sys.modules.pop("sample_wf", None)

    rc = main(
        [
            "backfill",
            "sample_wf:bf_wf",
            "--start",
            "2026-12-01",
            "--end",
            "2026-12-03",
            "--parallel",
            "2",
            "--local",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["mode"] == "local"
    assert out["total_partitions"] == 3
    assert [r["partition_key"] for r in out["runs"]] == [
        "business_date=2026-12-01",
        "business_date=2026-12-02",
        "business_date=2026-12-03",
    ]


def test_cli_cache_and_logs_subcommands(monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/cache/stats":
            return httpx.Response(200, json={"entries": 4, "hits": 2})
        if request.url.path == "/v1/cache/clear":
            return httpx.Response(200, json={"cleared": 4})
        if request.url.path == "/v1/workflows/wf-123/logs":
            return httpx.Response(200, json={"workflow_id": "wf-123", "logs": []})
        return httpx.Response(404, json={"error": "not found"})

    transport = httpx.MockTransport(handler)
    orig_client_cls = httpx.Client

    def mock_client(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = transport
        return orig_client_cls(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", mock_client)

    assert main(["cache", "stats"]) == 0
    assert json.loads(capsys.readouterr().out)["entries"] == 4

    assert main(["cache", "clear"]) == 0
    assert json.loads(capsys.readouterr().out)["cleared"] == 4

    assert main(["logs", "wf-123"]) == 0
    assert json.loads(capsys.readouterr().out)["workflow_id"] == "wf-123"


def test_cli_backfill_invalid_date_range() -> None:
    @task()
    def noop() -> int:
        return 1

    @workflow(name="noop_wf")
    def wf() -> int:
        return noop()

    with pytest.raises(ValueError, match="must be on or after"):
        from flowforge.cli import _date_range

        _date_range("2026-12-05", "2026-12-01")


def test_cli_replay_inspect_and_execute(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    mod_file = tmp_path / "replay_mod.py"
    mod_file.write_text(
        "\n".join(
            [
                "from flowforge import task",
                "",
                "@task()",
                "def calc_var(alpha: float) -> float:",
                '    print("replaying calc_var")',
                "    return alpha * 10.0",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    lineage_payload = {
        "workflow_id": "wf-rep-1",
        "status": "FAILED",
        "tasks": [
            {
                "task_id": "calc_var",
                "entrypoint": "replay_mod:calc_var",
                "params": {"alpha": 0.5},
                "status": "FAILED",
            }
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/workflows/wf-rep-1/lineage":
            return httpx.Response(200, json=lineage_payload)
        return httpx.Response(404, json={"error": "not found"})

    transport = httpx.MockTransport(handler)
    orig_client_cls = httpx.Client

    def mock_client(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = transport
        return orig_client_cls(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", mock_client)

    assert main(["replay", "wf-rep-1", "--inspect"]) == 0
    inspected = json.loads(capsys.readouterr().out)
    assert inspected["workflow_id"] == "wf-rep-1"

    assert main(["replay", "wf-rep-1"]) == 0
    replayed = json.loads(capsys.readouterr().out)
    assert replayed["ok"] is True
    assert replayed["task_id"] == "calc_var"
    assert "replaying calc_var" in replayed["stdout"]


def _patch_transport(monkeypatch: pytest.MonkeyPatch, handler: Any) -> None:
    transport = httpx.MockTransport(handler)
    orig_client_cls = httpx.Client

    def mock_client(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = transport
        return orig_client_cls(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", mock_client)


def _write_cli_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "cli_run_mod.py").write_text(
        "\n".join(
            [
                "from flowforge import task, workflow",
                "",
                "@task()",
                "def echo_partition(partition_key: str) -> str:",
                "    return partition_key",
                "",
                "@workflow(name='cli_run_wf')",
                "def cli_wf(partition_key: str = 'default') -> str:",
                "    return echo_partition(partition_key)",
                "",
                "",
                "def plain_function() -> int:",
                "    return 1",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    sys.modules.pop("cli_run_mod", None)


def test_load_workflow_errors(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from flowforge.cli import _date_range, _load_workflow, _select_replay_task

    _write_cli_module(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="module.*workflow_name"):
        _load_workflow("no-colon-target")
    with pytest.raises(TypeError, match="not a @workflow"):
        _load_workflow("cli_run_mod:plain_function")
    with pytest.raises(AttributeError):
        _load_workflow("cli_run_mod:missing_attr")

    assert _date_range("2026-12-01", "2026-12-01") == ["2026-12-01"]

    with pytest.raises(ValueError, match="no tasks"):
        _select_replay_task([], None)
    tasks = [
        {"task_id": "a", "status": "COMPLETED"},
        {"task_id": "b", "status": "FAILED"},
        {"task_id": "c", "status": "COMPLETED"},
    ]
    assert _select_replay_task(tasks, "c")["task_id"] == "c"
    assert _select_replay_task(tasks, None)["task_id"] == "b"
    assert _select_replay_task([tasks[0], tasks[2]], None)["task_id"] == "a"
    with pytest.raises(ValueError, match="not found"):
        _select_replay_task(tasks, "zzz")


def test_cli_run_local(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    _write_cli_module(tmp_path, monkeypatch)
    assert main(["run", "cli_run_mod:cli_wf", "--partition", "business_date=2026-12-02"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "COMPLETED"
    assert out["result"] == "business_date=2026-12-02"

    assert main(["run", "cli_run_mod:cli_wf"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["result"] == "default"


def test_cli_submit_status_lineage_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    _write_cli_module(tmp_path, monkeypatch)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path == "/v1/workflows":
            return httpx.Response(202, json={"workflow_id": "wf-cli-1", "status": "RUNNING"})
        if path == "/v1/workflows/wf-cli-1":
            return httpx.Response(200, json={"workflow_id": "wf-cli-1", "status": "RUNNING"})
        if path == "/v1/workflows/wf-cli-1/lineage":
            return httpx.Response(200, json={"workflow_id": "wf-cli-1", "tasks": []})
        if path == "/v1/workflows/wf-cli-1/cancel":
            return httpx.Response(200, json={"workflow_id": "wf-cli-1", "status": "CANCELLED"})
        return httpx.Response(404, json={"error": "not found"})

    _patch_transport(monkeypatch, handler)

    assert main(["submit", "cli_run_mod:cli_wf", "--partition", "business_date=2026-12-01"]) == 0
    assert json.loads(capsys.readouterr().out)["workflow_id"] == "wf-cli-1"

    assert main(["submit", "cli_run_mod:cli_wf"]) == 0
    assert json.loads(capsys.readouterr().out)["workflow_id"] == "wf-cli-1"

    assert main(["status", "wf-cli-1"]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "RUNNING"

    assert main(["lineage", "wf-cli-1"]) == 0
    assert json.loads(capsys.readouterr().out)["workflow_id"] == "wf-cli-1"

    assert main(["cancel", "wf-cli-1"]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "CANCELLED"


def test_cli_backfill_remote_and_sequential_local(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    _write_cli_module(tmp_path, monkeypatch)
    counter = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        counter["n"] += 1
        return httpx.Response(
            202, json={"workflow_id": f"wf-bf-{counter['n']}", "status": "RUNNING"}
        )

    _patch_transport(monkeypatch, handler)
    assert (
        main(
            [
                "backfill",
                "cli_run_mod:cli_wf",
                "--start",
                "2026-12-01",
                "--end",
                "2026-12-02",
            ]
        )
        == 0
    )
    out = json.loads(capsys.readouterr().out)
    assert out["mode"] == "remote"
    assert out["total_partitions"] == 2
    assert counter["n"] == 2

    assert (
        main(
            [
                "backfill",
                "cli_run_mod:cli_wf",
                "--start",
                "2026-12-05",
                "--end",
                "2026-12-05",
                "--parallel",
                "1",
                "--local",
            ]
        )
        == 0
    )
    out = json.loads(capsys.readouterr().out)
    assert out["mode"] == "local"
    assert out["runs"][0]["partition_key"] == "business_date=2026-12-05"


def test_cli_worker_command(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    class _FakeWorker:
        def __init__(self, *, coordinator_addr: str, cpu_cores: int | None) -> None:
            seen["coordinator_addr"] = coordinator_addr
            seen["cpu_cores"] = cpu_cores

        def run_forever(self) -> None:
            seen["ran"] = True

    monkeypatch.setattr("flowforge.cli.FlowforgeWorker", _FakeWorker)
    assert main(["worker", "--coordinator", "127.0.0.1:9999", "--cpus", "3"]) == 0
    assert seen == {"coordinator_addr": "127.0.0.1:9999", "cpu_cores": 3, "ran": True}


def test_cli_replay_failure_and_missing_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    (tmp_path / "replay_mod.py").write_text(
        "\n".join(
            [
                "from flowforge import task",
                "",
                "@task()",
                "def calc_var(alpha: float) -> float:",
                "    return alpha * 10.0",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    lineage_payload = {
        "workflow_id": "wf-rep-2",
        "status": "FAILED",
        "tasks": [
            {
                "task_id": "calc_var",
                "entrypoint": "replay_mod:calc_var",
                "params": {"alpha": "not-a-number"},
                "status": "FAILED",
            }
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/workflows/wf-rep-2/lineage":
            return httpx.Response(200, json=lineage_payload)
        return httpx.Response(404, json={"error": "not found"})

    _patch_transport(monkeypatch, handler)
    assert main(["replay", "wf-rep-2"]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is False

    with pytest.raises(ValueError, match="not found"):
        main(["replay", "wf-rep-2", "--task", "missing-task"])
