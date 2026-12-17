"""Core @task and @workflow decorators with static DAG tracing."""

from __future__ import annotations

import contextvars
import inspect
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, ParamSpec, TypeVar, overload

from flowforge.hashing import compute_ast_hash
from flowforge.models import (
    CachePolicy,
    ResourceSpec,
    RetryPolicy,
    WorkflowMetadata,
    WorkflowSpec,
)

P = ParamSpec("P")
R = TypeVar("R")

_ACTIVE_TRACE: contextvars.ContextVar[_DagTraceContext | None] = contextvars.ContextVar(
    "flowforge_active_trace", default=None
)


@dataclass(frozen=True)
class TaskRef:
    """Symbolic reference to an upstream task output during @workflow tracing."""

    task_id: str


@dataclass
class TracedNode:
    """Internal representation of a traced task call inside a @workflow."""

    task_id: str
    func: Callable[..., Any]
    entrypoint: str
    params: dict[str, Any]
    dependencies: list[str]
    dependency_inputs: dict[str, str]
    ast_hash: str
    resources: ResourceSpec
    cache_policy: CachePolicy
    retry_policy: RetryPolicy
    timeout_seconds: int
    estimated_duration_ms: int
    priority: int
    is_quality_gate: bool


@dataclass
class _DagTraceContext:
    """Collects task calls and dependency edges during @workflow compilation."""

    workflow_name: str
    nodes: dict[str, TracedNode] = field(default_factory=dict)
    call_counts: dict[str, int] = field(default_factory=dict)

    def next_task_id(self, base_name: str) -> str:
        count = self.call_counts.get(base_name, 0) + 1
        self.call_counts[base_name] = count
        if count == 1:
            return base_name
        return f"{base_name}_{count}"


class TaskWrapper[**P, R]:
    """Callable wrapper created by @task."""

    def __init__(
        self,
        func: Callable[P, R],
        *,
        name: str | None = None,
        cache: bool = True,
        retries: int = 3,
        timeout_seconds: int = 300,
        resources: dict[str, Any] | None = None,
        estimated_duration_ms: int = 1000,
        priority: int = 0,
        is_quality_gate: bool = False,
    ) -> None:
        self.func = func
        self.name = name or func.__name__
        self.entrypoint = f"{func.__module__}:{func.__qualname__}"
        self.ast_hash = compute_ast_hash(func)
        self.cache_policy = CachePolicy(enabled=cache)
        self.retry_policy = RetryPolicy(max_attempts=max(1, retries))
        self.timeout_seconds = timeout_seconds
        self.resources = ResourceSpec.from_dict(resources)
        self.estimated_duration_ms = estimated_duration_ms
        self.priority = priority
        self.is_quality_gate = is_quality_gate
        self.__name__ = func.__name__
        self.__doc__ = func.__doc__

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        trace = _ACTIVE_TRACE.get()
        if trace is None:
            # Direct execution outside a @workflow block (e.g. unit testing a single task).
            return self.func(*args, **kwargs)

        sig = inspect.signature(self.func)
        bound = sig.bind(*args, **kwargs)
        bound.apply_defaults()

        params: dict[str, Any] = {}
        dependencies: list[str] = []
        dependency_inputs: dict[str, str] = {}

        for param_name, val in bound.arguments.items():
            if isinstance(val, TaskRef):
                if val.task_id not in dependencies:
                    dependencies.append(val.task_id)
                dependency_inputs[param_name] = val.task_id
            else:
                params[param_name] = val

        task_id = trace.next_task_id(self.name)
        trace.nodes[task_id] = TracedNode(
            task_id=task_id,
            func=self.func,
            entrypoint=self.entrypoint,
            params=params,
            dependencies=dependencies,
            dependency_inputs=dependency_inputs,
            ast_hash=self.ast_hash,
            resources=self.resources,
            cache_policy=self.cache_policy,
            retry_policy=self.retry_policy,
            timeout_seconds=self.timeout_seconds,
            estimated_duration_ms=self.estimated_duration_ms,
            priority=self.priority,
            is_quality_gate=self.is_quality_gate,
        )
        # Returning TaskRef preserves static typing for downstream @task wiring during trace.
        return TaskRef(task_id=task_id)  # type: ignore[return-value]


class WorkflowWrapper[**P, R]:
    """Callable workflow definition created by @workflow."""

    def __init__(
        self,
        func: Callable[P, R],
        *,
        name: str | None = None,
        version: str = "1.0.0",
        concurrency_limit: int = 32,
        owner: str = "default",
    ) -> None:
        self.func = func
        self.name = name or func.__name__
        self.version = version
        self.concurrency_limit = concurrency_limit
        self.owner = owner
        self.__name__ = func.__name__
        self.__doc__ = func.__doc__

    def trace(
        self, *args: P.args, **kwargs: P.kwargs
    ) -> tuple[WorkflowSpec, dict[str, TracedNode], str | None]:
        """Trace the workflow function to extract its DAG and executable nodes."""
        from flowforge.dag import build_workflow_spec

        ctx = _DagTraceContext(workflow_name=self.name)
        sla_seconds: float | None = None
        raw_sla = kwargs.pop("sla_seconds", None)
        if isinstance(raw_sla, (int, float)):
            sla_seconds = float(raw_sla)
        token = _ACTIVE_TRACE.set(ctx)
        try:
            result = self.func(*args, **kwargs)
        finally:
            _ACTIVE_TRACE.reset(token)

        partition_key = kwargs.get("partition_key")
        partition_str = str(partition_key) if partition_key is not None else None
        terminal_task = result.task_id if isinstance(result, TaskRef) else None

        spec = build_workflow_spec(
            name=self.name,
            version=self.version,
            concurrency_limit=self.concurrency_limit,
            metadata=WorkflowMetadata(
                owner=self.owner,
                partition_key=partition_str,
                sla_seconds=sla_seconds,
            ),
            nodes=list(ctx.nodes.values()),
        )
        return spec, ctx.nodes, terminal_task

    def compile(self, *args: P.args, **kwargs: P.kwargs) -> WorkflowSpec:
        """Compile the workflow into a validated WorkflowSpec."""
        spec, _, _ = self.trace(*args, **kwargs)
        return spec

    def run(self, *args: P.args, **kwargs: P.kwargs) -> Any:
        """Execute the workflow locally in-process."""
        from flowforge.runner.local import LocalRunner

        spec, nodes, terminal_task = self.trace(*args, **kwargs)
        runner = LocalRunner()
        results = runner.execute(spec, nodes)
        if terminal_task is not None:
            return results.get(terminal_task)
        return results

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Any:
        return self.run(*args, **kwargs)


@overload
def task[**P, R](func: Callable[P, R]) -> TaskWrapper[P, R]: ...


@overload
def task(
    func: None = None,
    *,
    name: str | None = None,
    cache: bool = True,
    retries: int = 3,
    timeout_seconds: int = 300,
    resources: dict[str, Any] | None = None,
    estimated_duration_ms: int = 1000,
    priority: int = 0,
) -> Callable[[Callable[P, R]], TaskWrapper[P, R]]: ...


def task[**P, R](
    func: Callable[P, R] | None = None,
    *,
    name: str | None = None,
    cache: bool = True,
    retries: int = 3,
    timeout_seconds: int = 300,
    resources: dict[str, Any] | None = None,
    estimated_duration_ms: int = 1000,
    priority: int = 0,
) -> TaskWrapper[P, R] | Callable[[Callable[P, R]], TaskWrapper[P, R]]:
    """Decorate a Python function as a Flowforge task node."""

    def wrapper(fn: Callable[P, R]) -> TaskWrapper[P, R]:
        return TaskWrapper(
            fn,
            name=name,
            cache=cache,
            retries=retries,
            timeout_seconds=timeout_seconds,
            resources=resources,
            estimated_duration_ms=estimated_duration_ms,
            priority=priority,
        )

    if func is not None:
        return wrapper(func)
    return wrapper


@overload
def workflow[**P, R](func: Callable[P, R]) -> WorkflowWrapper[P, R]: ...


@overload
def workflow(
    func: None = None,
    *,
    name: str | None = None,
    version: str = "1.0.0",
    concurrency_limit: int = 32,
    owner: str = "default",
) -> Callable[[Callable[P, R]], WorkflowWrapper[P, R]]: ...


def workflow[**P, R](
    func: Callable[P, R] | None = None,
    *,
    name: str | None = None,
    version: str = "1.0.0",
    concurrency_limit: int = 32,
    owner: str = "default",
) -> WorkflowWrapper[P, R] | Callable[[Callable[P, R]], WorkflowWrapper[P, R]]:
    """Decorate a Python function as a Flowforge DAG workflow."""

    def wrapper(fn: Callable[P, R]) -> WorkflowWrapper[P, R]:
        return WorkflowWrapper(
            fn,
            name=name,
            version=version,
            concurrency_limit=concurrency_limit,
            owner=owner,
        )

    if func is not None:
        return wrapper(func)
    return wrapper
