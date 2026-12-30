#!/usr/bin/env python3
"""Enforce Python coverage gates from a coverage.py JSON report.

Hybrid gate (P3 decision): a total floor plus per-module floors for the
modules that were weakest at baseline. Floors sit a few points below the
measured values so platform differences (for example, the distributed E2E
tests being skipped when the engine binary is not built) do not flake CI.

Usage:
    python3 tests/scripts/check_python_coverage.py [path/to/coverage.json]
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

TOTAL_MIN = 85.0
MODULE_FLOORS: dict[str, float] = {
    "io/columnar.py": 90.0,
    "io/database.py": 80.0,
    "worker/sandbox.py": 90.0,
    "worker/agent.py": 80.0,
    "cli.py": 90.0,
}


def _load_report(path: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return data


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    report_path = Path(args[0]) if args else Path("sdk/python/coverage.json")
    if not report_path.exists():
        print(f"ERROR: coverage report not found: {report_path}", file=sys.stderr)
        print("Generate it with: pytest --cov-report=json:coverage.json", file=sys.stderr)
        return 1

    report = _load_report(report_path)
    files: dict[str, Any] = report.get("files", {})

    def percent_for(suffix: str) -> float | None:
        for name, info in files.items():
            if name.endswith(suffix):
                summary = info.get("summary", {})
                covered: float | None = summary.get("percent_covered")
                return covered
        return None

    failures = 0
    total: float = report.get("totals", {}).get("percent_covered", 0.0)
    if total < TOTAL_MIN:
        print(f"ERROR: total coverage {total:.1f}% is below gate {TOTAL_MIN}%", file=sys.stderr)
        failures += 1
    else:
        print(f"OK: total coverage {total:.1f}% >= {TOTAL_MIN}%")

    for suffix, floor in MODULE_FLOORS.items():
        pct = percent_for(suffix)
        if pct is None:
            print(f"ERROR: module {suffix} missing from coverage report", file=sys.stderr)
            failures += 1
        elif pct < floor:
            print(f"ERROR: {suffix} coverage {pct:.1f}% is below floor {floor}%", file=sys.stderr)
            failures += 1
        else:
            print(f"OK: {suffix} coverage {pct:.1f}% >= {floor}%")

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
