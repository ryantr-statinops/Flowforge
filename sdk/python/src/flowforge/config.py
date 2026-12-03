"""Configuration models for Flowforge client, local runner, and workers."""

from __future__ import annotations

import os
from pathlib import Path

from pydantic import BaseModel, Field


class FlowforgeConfig(BaseModel):
    """Runtime configuration for Flowforge SDK and workers."""

    coordinator_http_url: str = Field(
        default_factory=lambda: os.getenv("FLOWFORGE_HTTP_URL", "http://localhost:8080")
    )
    coordinator_grpc_addr: str = Field(
        default_factory=lambda: os.getenv("FLOWFORGE_GRPC_ADDR", "localhost:9090")
    )
    auth_token: str | None = Field(default_factory=lambda: os.getenv("FLOWFORGE_AUTH_TOKEN"))
    artifact_dir: Path = Field(
        default_factory=lambda: Path(os.getenv("FLOWFORGE_ARTIFACT_DIR", ".flowforge/artifacts"))
    )
    default_concurrency: int = Field(default=32, ge=1)
    request_timeout_seconds: float = Field(default=30.0, gt=0.0)
