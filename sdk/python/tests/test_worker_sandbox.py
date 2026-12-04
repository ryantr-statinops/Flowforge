"""Unit tests for isolated subprocess task sandbox."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from flowforge.worker.sandbox import run_in_subprocess


def test_sandbox_executes_task_and_captures_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mod = tmp_path / "sb_tasks.py"
    mod.write_text(
        "\n".join(
            [
                "from flowforge import task",
                "",
                "@task()",
                "def compute(x: int) -> dict[str, int]:",
                '    print(f"running x={x}")',
                '    return {"val": x * 2}',
                "",
                "@task()",
                "def slow() -> int:",
                "    import time",
                "    time.sleep(2.0)",
                "    return 1",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("PYTHONPATH", f"{tmp_path}:{monkeypatch.setenv.__name__}")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path) + (f":{sys.path[0]}" if sys.path else ""))

    res = run_in_subprocess("sb_tasks:compute", '{"x": 21}')
    assert res.ok is True
    assert "running x=21" in res.stdout
    assert res.output_artifacts["return_json"] == '{"val":42}'

    timed_out = run_in_subprocess("sb_tasks:slow", "{}", timeout_seconds=0.1)
    assert timed_out.ok is False
    assert "timed out" in timed_out.error_message
