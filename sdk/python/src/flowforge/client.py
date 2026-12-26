"""HTTP client for submitting and inspecting workflows on the Go Coordinator."""

from __future__ import annotations

from typing import Any

import httpx
import orjson

from flowforge.config import FlowforgeConfig
from flowforge.exceptions import RemoteSubmissionError
from flowforge.models import WorkflowSpec


class FlowforgeClient:
    """Synchronous client communicating with the Flowforge Coordinator REST API."""

    def __init__(self, config: FlowforgeConfig | None = None) -> None:
        self.config = config or FlowforgeConfig()
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.config.auth_token:
            headers["Authorization"] = f"Bearer {self.config.auth_token}"
        self._client = httpx.Client(
            base_url=self.config.coordinator_http_url.rstrip("/"),
            headers=headers,
            timeout=self.config.request_timeout_seconds,
        )

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self._client.close()

    def __enter__(self) -> FlowforgeClient:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def submit_workflow(self, spec: WorkflowSpec, *, trace_id: str | None = None) -> dict[str, Any]:
        """Submit a compiled WorkflowSpec to POST /v1/workflows.

        When ``trace_id`` is given it is sent as the ``X-Trace-Id`` header so
        the coordinator can propagate it to workers and logs. When omitted,
        the coordinator generates one and returns it in the response.
        """
        payload = orjson.dumps(spec.model_dump())
        headers = {"X-Trace-Id": trace_id} if trace_id else None
        return self._request("POST", "/v1/workflows", content=payload, headers=headers)

    def get_workflow(self, workflow_id: str) -> dict[str, Any]:
        """Fetch workflow status from GET /v1/workflows/{id}."""
        return self._request("GET", f"/v1/workflows/{workflow_id}")

    def cancel_workflow(self, workflow_id: str) -> dict[str, Any]:
        """Cancel a running workflow via POST /v1/workflows/{id}/cancel."""
        return self._request("POST", f"/v1/workflows/{workflow_id}/cancel")

    def get_lineage(self, workflow_id: str) -> dict[str, Any]:
        """Retrieve content-addressed lineage via GET /v1/workflows/{id}/lineage."""
        return self._request("GET", f"/v1/workflows/{workflow_id}/lineage")

    def get_logs(self, workflow_id: str) -> dict[str, Any]:
        """Retrieve captured task logs via GET /v1/workflows/{id}/logs."""
        return self._request("GET", f"/v1/workflows/{workflow_id}/logs")

    def get_cache_stats(self) -> dict[str, Any]:
        """Fetch Merkle cache statistics via GET /v1/cache/stats."""
        return self._request("GET", "/v1/cache/stats")

    def clear_cache(self) -> dict[str, Any]:
        """Clear Merkle cache entries via POST /v1/cache/clear."""
        return self._request("POST", "/v1/cache/clear")

    def _request(
        self,
        method: str,
        path: str,
        *,
        content: bytes | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        try:
            resp = self._client.request(method, path, content=content, headers=headers)
            resp.raise_for_status()
            data: dict[str, Any] = orjson.loads(resp.content)
            return data
        except httpx.HTTPError as exc:
            raise RemoteSubmissionError(
                f"Coordinator request {method} {path} failed: {exc}"
            ) from exc
