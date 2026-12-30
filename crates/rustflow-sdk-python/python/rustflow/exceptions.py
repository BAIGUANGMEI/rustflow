"""Exceptions raised by the rustflow Python SDK."""


class RustflowError(RuntimeError):
    """Base exception for rustflow SDK errors."""


class FlowCancelledError(RustflowError):
    """Raised when a flow or task observes a live server cancellation signal."""


class TaskAbortedError(RustflowError):
    """Raised when the orchestration rule pipeline aborts a task transition."""
