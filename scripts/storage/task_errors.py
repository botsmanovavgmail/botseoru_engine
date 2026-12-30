"""Shared error types for fail-closed Wordstat task processing."""


class TaskInfrastructureError(RuntimeError):
    """An infrastructure failure that must stop the batch without recollection."""
