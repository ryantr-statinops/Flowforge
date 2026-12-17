"""Zero-infrastructure in-process DAG runner for local testing and debugging."""

from __future__ import annotations

import time
from typing import Any

from flowforge.decorators import TracedNode
from flowforge.exceptions import QualityGateError
from flowforge.hashing import compute_merkle_hash
from flowforge.models import WorkflowSpec


class LocalRunner:
    """Executes a compiled WorkflowSpec in-process with deterministic Merkle caching."""

    def __init__(self, *, enable_cache: bool = True) -> None:
        self.enable_cache = enable_cache
        self._cache: dict[str, tuple[Any, str]] = {}
        self.last_cache_hits: set[str] = set()
        self.last_merkle_hashes: dict[str, str] = {}

    def execute(self, spec: WorkflowSpec, nodes: dict[str, TracedNode]) -> dict[str, Any]:
        """Execute all tasks in topological order and return task outputs by task_id."""
        results: dict[str, Any] = {}
        merkle_hashes: dict[str, str] = {}
        self.last_cache_hits = set()
        self.last_merkle_hashes = {}

        for task_spec in spec.tasks:
            node = nodes[task_spec.task_id]
            upstream_hashes = {dep_id: merkle_hashes[dep_id] for dep_id in task_spec.dependencies}
            node_hash = compute_merkle_hash(
                ast_hash=task_spec.ast_hash,
                params=task_spec.params,
                upstream_hashes=upstream_hashes,
            )

            if self.enable_cache and task_spec.cache_policy.enabled and node_hash in self._cache:
                cached_val, cached_hash = self._cache[node_hash]
                results[task_spec.task_id] = cached_val
                merkle_hashes[task_spec.task_id] = cached_hash
                self.last_cache_hits.add(task_spec.task_id)
                self.last_merkle_hashes[task_spec.task_id] = cached_hash
                continue

            call_kwargs: dict[str, Any] = dict(task_spec.params)
            for param_name, upstream_id in task_spec.dependency_inputs.items():
                call_kwargs[param_name] = results[upstream_id]

            output = self._run_with_retries(node, call_kwargs)
            results[task_spec.task_id] = output
            merkle_hashes[task_spec.task_id] = node_hash
            self.last_merkle_hashes[task_spec.task_id] = node_hash

            if self.enable_cache and task_spec.cache_policy.enabled:
                self._cache[node_hash] = (output, node_hash)

        return results

    def _run_with_retries(self, node: TracedNode, call_kwargs: dict[str, Any]) -> Any:
        attempts = 1 if node.is_quality_gate else node.retry_policy.max_attempts
        delay_sec = node.retry_policy.backoff_initial_ms / 1000.0
        last_err: Exception | None = None

        for attempt in range(1, attempts + 1):
            try:
                return node.func(**call_kwargs)
            except QualityGateError:
                raise
            except Exception as exc:
                last_err = exc
                if attempt < attempts and delay_sec > 0:
                    time.sleep(min(delay_sec, 0.05))
                    delay_sec *= node.retry_policy.backoff_multiplier

        if last_err is not None:
            raise last_err
        return None
