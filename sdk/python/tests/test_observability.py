"""Validation of the sample Grafana dashboard against the /metrics exposition."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
DASHBOARD = REPO_ROOT / "docs" / "assets" / "grafana-dashboard.json"

ALLOWED_METRICS = {
    "flowforge_workflows_submitted_total",
    "flowforge_workflows_cancelled_total",
    "flowforge_workers_connected",
    "flowforge_tasks_dispatched_total",
    "flowforge_tasks_completed_total",
    "flowforge_tasks_failed_total",
    "flowforge_tasks_retried_total",
    "flowforge_tasks_cached_total",
    "flowforge_leases_expired_total",
    "flowforge_cache_hits_total",
    "flowforge_cache_misses_total",
    "flowforge_active_leases",
    "flowforge_active_workflows",
}

REQUIRED_METRICS = {
    "flowforge_workers_connected",
    "flowforge_tasks_dispatched_total",
    "flowforge_tasks_completed_total",
    "flowforge_tasks_failed_total",
    "flowforge_tasks_retried_total",
    "flowforge_tasks_cached_total",
    "flowforge_leases_expired_total",
    "flowforge_active_leases",
    "flowforge_active_workflows",
    "flowforge_cache_hits_total",
    "flowforge_cache_misses_total",
}


def _load_dashboard() -> dict[str, Any]:
    data: dict[str, Any] = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    return data


def test_grafana_dashboard_structure() -> None:
    dashboard = _load_dashboard()
    assert dashboard["title"] == "Flowforge Coordinator"
    panels = dashboard["panels"]
    assert isinstance(panels, list) and len(panels) >= 10
    for panel in panels:
        assert panel["title"]
        assert panel["type"]
        assert panel["targets"], f"panel {panel.get('title')} has no targets"
        for target in panel["targets"]:
            assert target["expr"].strip()


def test_grafana_dashboard_queries_use_exposed_metrics() -> None:
    dashboard = _load_dashboard()
    seen: set[str] = set()
    for panel in dashboard["panels"]:
        for target in panel["targets"]:
            expr = str(target["expr"])
            found = set(re.findall(r"flowforge_[a-z0-9_]+", expr))
            assert found, f"panel {panel['title']} query references no flowforge metric: {expr}"
            unknown = found - ALLOWED_METRICS
            assert not unknown, f"panel {panel['title']} uses unknown metrics: {unknown}"
            seen |= found
    missing = REQUIRED_METRICS - seen
    assert not missing, f"dashboard does not cover metrics: {sorted(missing)}"
