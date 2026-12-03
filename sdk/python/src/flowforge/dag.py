"""DAG builder and static validation helpers for the Python SDK."""

from __future__ import annotations

import uuid
from collections import deque
from typing import TYPE_CHECKING

from flowforge.exceptions import CycleDetectedError, WorkflowValidationError
from flowforge.models import TaskSpec, WorkflowMetadata, WorkflowSpec

if TYPE_CHECKING:
    from flowforge.decorators import TracedNode


def topological_order(tasks: list[TaskSpec]) -> list[TaskSpec]:
    """Return tasks in deterministic topological order, raising CycleDetectedError on cycles."""
    by_id: dict[str, TaskSpec] = {}
    in_degree: dict[str, int] = {}
    children: dict[str, list[str]] = {}

    for t in tasks:
        if t.task_id in by_id:
            raise WorkflowValidationError(f"Duplicate task_id: {t.task_id}")
        by_id[t.task_id] = t
        in_degree[t.task_id] = 0
        children[t.task_id] = []

    for t in tasks:
        for dep in t.dependencies:
            if dep not in by_id:
                raise WorkflowValidationError(f"Task '{t.task_id}' depends on unknown task '{dep}'")
            in_degree[t.task_id] += 1
            children[dep].append(t.task_id)

    queue: deque[str] = deque(tid for tid, deg in in_degree.items() if deg == 0)
    ordered: list[TaskSpec] = []

    while queue:
        curr = queue.popleft()
        ordered.append(by_id[curr])
        for child in children[curr]:
            in_degree[child] -= 1
            if in_degree[child] == 0:
                queue.append(child)

    if len(ordered) != len(tasks):
        raise CycleDetectedError("Workflow DAG contains a dependency cycle")

    return ordered


def build_workflow_spec(
    *,
    name: str,
    version: str,
    concurrency_limit: int,
    metadata: WorkflowMetadata,
    nodes: list[TracedNode],
    workflow_id: str | None = None,
) -> WorkflowSpec:
    """Compile traced nodes into a validated WorkflowSpec."""
    task_specs = [
        TaskSpec(
            task_id=n.task_id,
            entrypoint=n.entrypoint,
            params=n.params,
            dependencies=n.dependencies,
            dependency_inputs=n.dependency_inputs,
            ast_hash=n.ast_hash,
            resources=n.resources,
            cache_policy=n.cache_policy,
            retry_policy=n.retry_policy,
            timeout_seconds=n.timeout_seconds,
            estimated_duration_ms=n.estimated_duration_ms,
            priority=n.priority,
            is_quality_gate=n.is_quality_gate,
        )
        for n in nodes
    ]

    ordered = topological_order(task_specs)
    wf_id = workflow_id or f"wf_{name}_{uuid.uuid4().hex[:12]}"

    return WorkflowSpec(
        workflow_id=wf_id,
        name=name,
        version=version,
        metadata=metadata,
        concurrency_limit=concurrency_limit,
        tasks=ordered,
    )
