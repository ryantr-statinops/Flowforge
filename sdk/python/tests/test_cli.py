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
