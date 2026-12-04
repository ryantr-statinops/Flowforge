"""Subprocess task isolation runner for Flowforge Python workers."""

from __future__ import annotations

import argparse
import importlib
import json
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import orjson

from flowforge.exceptions import QualityGateError


@dataclass(frozen=True)
class SandboxResult:
    """Outcome from executing a task entrypoint inside a child subprocess."""

    ok: bool
    output_artifacts: dict[str, str]
    stdout: str
    stderr: str
    error_message: str = ""
    non_retryable: bool = False
    preempted: bool = False


def resolve_entrypoint(entrypoint: str) -> Callable[..., Any]:
    """Import and return the callable referenced by '<module>:<attr>'."""
    if ":" not in entrypoint:
        raise ValueError(f"Invalid entrypoint '{entrypoint}', expected 'module:func'")
    mod_name, attr_path = entrypoint.split(":", 1)
    obj: Any = importlib.import_module(mod_name)
    for part in attr_path.split("."):
        obj = getattr(obj, part)
    if not callable(obj):
        raise TypeError(f"Entrypoint '{entrypoint}' is not callable")
    return obj  # type: ignore[no-any-return]


def run_in_subprocess(
    entrypoint: str,
    params_json: str,
    *,
    timeout_seconds: float | None = None,
    on_spawn: Callable[[subprocess.Popen[str]], None] | None = None,
) -> SandboxResult:
    """Execute a task entrypoint in an isolated child Python process."""
    with tempfile.NamedTemporaryFile(prefix="ff_res_", suffix=".json", delete=False) as tf:
        result_path = Path(tf.name)

    payload = json.dumps({"entrypoint": entrypoint, "params_json": params_json})
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    extra_paths = [p for p in sys.path if p]
    if existing_pp:
        extra_paths.append(existing_pp)
    env["PYTHONPATH"] = os.pathsep.join(dict.fromkeys(extra_paths))

    proc = subprocess.Popen(
        [sys.executable, "-m", "flowforge.worker.sandbox", "--result-file", str(result_path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    if on_spawn is not None:
        on_spawn(proc)

    try:
        stdout_text, stderr_text = proc.communicate(input=payload, timeout=timeout_seconds)
    except subprocess.TimeoutExpired:
        proc.kill()
        stdout_text, stderr_text = proc.communicate()
        result_path.unlink(missing_ok=True)
        return SandboxResult(
            ok=False,
            output_artifacts={},
            stdout=stdout_text,
            stderr=stderr_text,
            error_message=f"task timed out after {timeout_seconds}s",
        )

    try:
        if proc.returncode < 0:
            return SandboxResult(
                ok=False,
                output_artifacts={},
                stdout=stdout_text,
                stderr=stderr_text,
                error_message=f"task terminated by signal {-proc.returncode}",
                preempted=True,
            )

        if result_path.exists() and result_path.stat().st_size > 0:
            data = orjson.loads(result_path.read_bytes())
            return SandboxResult(
                ok=bool(data.get("ok")),
                output_artifacts=dict(data.get("output_artifacts") or {}),
                stdout=stdout_text,
                stderr=stderr_text,
                error_message=str(data.get("error_message", "")),
                non_retryable=bool(data.get("non_retryable", False)),
            )

        return SandboxResult(
            ok=False,
            output_artifacts={},
            stdout=stdout_text,
            stderr=stderr_text,
            error_message=f"sandbox exited with code {proc.returncode} without result",
        )
    finally:
        result_path.unlink(missing_ok=True)


def _sandbox_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--result-file", required=True)
    args = parser.parse_args(argv)
    result_path = Path(args.result_file)

    try:
        req = json.loads(sys.stdin.read() or "{}")
        fn = resolve_entrypoint(str(req["entrypoint"]))
        params_raw = str(req.get("params_json") or "{}")
        params: dict[str, Any] = orjson.loads(params_raw) if params_raw else {}
        result = fn(**params)

        out_artifacts: dict[str, str] = {}
        if isinstance(result, str):
            out_artifacts["return"] = result
        elif result is not None:
            out_artifacts["return_json"] = orjson.dumps(result).decode("utf-8")

        result_path.write_bytes(orjson.dumps({"ok": True, "output_artifacts": out_artifacts}))
        return 0
    except Exception as exc:
        result_path.write_bytes(
            orjson.dumps(
                {
                    "ok": False,
                    "error_message": str(exc),
                    "non_retryable": isinstance(exc, QualityGateError),
                }
            )
        )
        return 1


if __name__ == "__main__":
    sys.exit(_sandbox_main())
