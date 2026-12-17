"""Typed exception hierarchy for the Flowforge Python SDK."""


class FlowforgeError(Exception):
    """Base exception for all Flowforge SDK errors."""


class WorkflowValidationError(FlowforgeError):
    """Raised when a workflow or task definition fails static validation."""


class CycleDetectedError(WorkflowValidationError):
    """Raised when a workflow DAG contains a dependency cycle."""


class QualityGateError(FlowforgeError):
    """Raised when a fail-fast data quality or reconciliation check fails."""


class TaskTimeoutError(FlowforgeError):
    """Raised when a task exceeds its configured timeout."""


class RemoteSubmissionError(FlowforgeError):
    """Raised when communicating with the Go Coordinator fails."""
