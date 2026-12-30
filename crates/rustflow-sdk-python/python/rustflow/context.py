"""ContextVar-backed runtime contexts for flows, tasks, and structured logging."""

from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Optional

from .exceptions import RustflowError


@dataclass
class CachedResult:
    """Returned by a cached task when execution was skipped on a server cache hit."""

    data_ref: str


@dataclass
class FlowRunContext:
    session: Any
    flow_run_id: str


@dataclass
class TaskRunContext:
    session: Any
    task_run_id: str
    task_name: str
    attempt: int
    data_ref: Optional[str] = field(default=None)

    def set_data_ref(self, uri: str) -> None:
        self.data_ref = uri


class RunLogger:
    """Structured logger forwarding entries to the Rust LogBatcher."""

    def __init__(self, session: Any, logger_name: str, task_run_id: Optional[str] = None) -> None:
        self._session = session
        self._logger_name = logger_name
        self._task_run_id = task_run_id

    def info(self, message: str) -> None:
        self._session.emit_log("INFO", self._logger_name, str(message), self._task_run_id)

    def warning(self, message: str) -> None:
        self._session.emit_log("WARN", self._logger_name, str(message), self._task_run_id)

    def error(self, message: str) -> None:
        self._session.emit_log("ERROR", self._logger_name, str(message), self._task_run_id)


_current_flow: ContextVar[Optional[FlowRunContext]] = ContextVar("rustflow_current_flow", default=None)
_current_task: ContextVar[Optional[TaskRunContext]] = ContextVar("rustflow_current_task", default=None)


def get_flow_context() -> FlowRunContext:
    ctx = _current_flow.get()
    if ctx is None:
        raise RustflowError("No active rustflow @flow context")
    return ctx


def get_task_context() -> Optional[TaskRunContext]:
    return _current_task.get()


def get_run_logger() -> RunLogger:
    task_ctx = _current_task.get()
    if task_ctx is not None:
        return RunLogger(task_ctx.session, task_ctx.task_name, task_ctx.task_run_id)
    flow_ctx = get_flow_context()
    return RunLogger(flow_ctx.session, "flow", None)
