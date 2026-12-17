"""Pydantic v2 models matching the canonical Flowforge DAG JSON specification."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class ResourceSpec(BaseModel):
    """Hardware resource requirements for a task."""

    cpu_cores: int = Field(default=1, ge=1)
    memory_mb: int = Field(default=512, ge=64)
    gpu_required: bool = False

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> ResourceSpec:
        """Normalize shorthand resource dicts like {'cpu': 4, 'ram': '8GB'}."""
        if not raw:
            return cls()
        cpu = int(raw.get("cpu_cores", raw.get("cpu", 1)))
        gpu = bool(raw.get("gpu_required", raw.get("gpu", False)))
        mem_raw = raw.get("memory_mb", raw.get("ram", 512))
        memory_mb = _parse_memory_mb(mem_raw)
        return cls(cpu_cores=cpu, memory_mb=memory_mb, gpu_required=gpu)


def _parse_memory_mb(value: Any) -> int:
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip().upper()
        if text.endswith("GB"):
            return int(float(text[:-2].strip()) * 1024)
        if text.endswith("MB"):
            return int(float(text[:-2].strip()))
    return int(value)


class RetryPolicy(BaseModel):
    """Retry configuration for a task."""

    max_attempts: int = Field(default=3, ge=1)
    backoff_initial_ms: int = Field(default=1000, ge=0)
    backoff_multiplier: float = Field(default=2.0, ge=1.0)


class CachePolicy(BaseModel):
    """Content-addressed caching policy for a task."""

    enabled: bool = True
    key_strategy: str = "content_addressed"


class TaskSpec(BaseModel):
    """Canonical task node specification sent to the Go Coordinator."""

    task_id: str
    operator: str = "python_function"
    entrypoint: str
    params: dict[str, Any] = Field(default_factory=dict)
    dependencies: list[str] = Field(default_factory=list)
    dependency_inputs: dict[str, str] = Field(default_factory=dict)
    ast_hash: str
    resources: ResourceSpec = Field(default_factory=ResourceSpec)
    cache_policy: CachePolicy = Field(default_factory=CachePolicy)
    retry_policy: RetryPolicy = Field(default_factory=RetryPolicy)
    timeout_seconds: int = Field(default=300, ge=1)
    estimated_duration_ms: int = Field(default=1000, ge=1)
    priority: int = 0
    is_quality_gate: bool = False


class WorkflowMetadata(BaseModel):
    """Metadata attached to a compiled workflow run."""

    owner: str = "default"
    git_commit: str | None = None
    partition_key: str | None = None
    sla_seconds: float | None = Field(default=None, ge=0)


class WorkflowSpec(BaseModel):
    """Canonical workflow DAG specification."""

    workflow_id: str
    name: str
    version: str = "1.0.0"
    metadata: WorkflowMetadata = Field(default_factory=WorkflowMetadata)
    concurrency_limit: int = Field(default=32, ge=1)
    tasks: list[TaskSpec] = Field(default_factory=list)
