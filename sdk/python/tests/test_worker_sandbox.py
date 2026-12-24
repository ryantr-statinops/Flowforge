"""Unit tests for isolated subprocess task sandbox."""

from __future__ import annotations

import io
import json
import sys
from pathlib import Path
from typing import Any

import pytest

from flowforge.worker.sandbox import _sandbox_main, resolve_entrypoint, run_in_subprocess


def _write_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    mod = tmp_path / "sb_more_tasks.py"
    mod.write_text(
        "\n".join(
            [
                "import os",
                "import signal",
                "import sys",
                "",
                "from flowforge.exceptions import QualityGateError",
                "",
                "NOT_CALLABLE = 42",
                "",
                "",
                "def compute(x: int) -> dict[str, int]:",
                "    return {'val': x * 2}",
                "",
                "",
                "def nothing() -> None:",
                "    return None",
                "",
                "",
                "def boom() -> None:",
                "    raise ValueError('kaboom')",
                "",
                "",
                "def gate() -> None:",
                "    raise QualityGateError('quality gate failed')",
                "",
                "",
                "def self_exit() -> None:",
                "    sys.exit(0)",
                "",
                "",
                "def self_kill() -> None:",
                "    os.kill(os.getpid(), signal.SIGKILL)",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path) + (f":{sys.path[0]}" if sys.path else ""))
    monkeypatch.syspath_prepend(str(tmp_path))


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


def test_resolve_entrypoint_errors(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _write_module(tmp_path, monkeypatch)
    with pytest.raises(ValueError, match="module:func"):
        resolve_entrypoint("no-colon-here")
    with pytest.raises(ModuleNotFoundError):
        resolve_entrypoint("missing_module_xyz:func")
    with pytest.raises(AttributeError):
        resolve_entrypoint("sb_more_tasks:missing_func")
    with pytest.raises(TypeError, match="not callable"):
        resolve_entrypoint("sb_more_tasks:NOT_CALLABLE")
    assert callable(resolve_entrypoint("sb_more_tasks:compute"))


def test_sandbox_main_success_and_none_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_module(tmp_path, monkeypatch)
    result_path = tmp_path / "result.json"
    monkeypatch.setattr(
        sys,
        "stdin",
        io.StringIO('{"entrypoint": "sb_more_tasks:compute", "params_json": "{\\"x\\": 3}"}'),
    )
    assert _sandbox_main(["--result-file", str(result_path)]) == 0
    data = json.loads(result_path.read_bytes())
    assert data["ok"] is True
    assert data["output_artifacts"]["return_json"] == '{"val":6}'

    monkeypatch.setattr(
        sys, "stdin", io.StringIO('{"entrypoint": "sb_more_tasks:nothing", "params_json": "{}"}')
    )
    assert _sandbox_main(["--result-file", str(result_path)]) == 0
    assert json.loads(result_path.read_bytes())["output_artifacts"] == {}


def test_sandbox_main_error_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _write_module(tmp_path, monkeypatch)
    result_path = tmp_path / "result.json"

    monkeypatch.setattr(
        sys, "stdin", io.StringIO('{"entrypoint": "sb_more_tasks:gate", "params_json": "{}"}')
    )
    assert _sandbox_main(["--result-file", str(result_path)]) == 1
    data = json.loads(result_path.read_bytes())
    assert data["ok"] is False
    assert data["non_retryable"] is True

    monkeypatch.setattr(
        sys, "stdin", io.StringIO('{"entrypoint": "sb_more_tasks:boom", "params_json": "{}"}')
    )
    assert _sandbox_main(["--result-file", str(result_path)]) == 1
    data = json.loads(result_path.read_bytes())
    assert data["non_retryable"] is False
    assert "kaboom" in data["error_message"]

    monkeypatch.setattr(sys, "stdin", io.StringIO("{}"))
    assert _sandbox_main(["--result-file", str(result_path)]) == 1
    assert json.loads(result_path.read_bytes())["ok"] is False


def test_run_in_subprocess_failure_modes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _write_module(tmp_path, monkeypatch)
    spawned: list[Any] = []

    failed = run_in_subprocess(
        "sb_more_tasks:boom", "{}", on_spawn=lambda proc: spawned.append(proc)
    )
    assert failed.ok is False
    assert "kaboom" in failed.error_message
    assert failed.non_retryable is False
    assert spawned, "on_spawn callback must be invoked"

    gated = run_in_subprocess("sb_more_tasks:gate", "{}")
    assert gated.ok is False
    assert gated.non_retryable is True

    exited = run_in_subprocess("sb_more_tasks:self_exit", "{}")
    assert exited.ok is False
    assert "without result" in exited.error_message

    killed = run_in_subprocess("sb_more_tasks:self_kill", "{}")
    assert killed.ok is False
    assert killed.preempted is True
    assert "signal" in killed.error_message
