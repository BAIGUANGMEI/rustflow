"""ContextVar-backed runtime contexts for flows, tasks, futures, and structured logging."""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from contextvars import ContextVar
from dataclasses import dataclass, field
from threading import Condition
from typing import Any, Optional

from .exceptions import RustflowError


@dataclass
class CachedResult:
    """Returned by a cached task when execution was skipped and no readable store exists."""

    data_ref: str


class TaskFuture:
    """Handle representing a task submitted for concurrent execution via `.submit()` / `.map()`."""

    def __init__(self, future: Optional[Future[Any]], task_name: str) -> None:
        self._future: Optional[Future[Any]] = future
        self.task_name = task_name
        self.task_run_id: Optional[str] = None

    def _require_future(self) -> Future[Any]:
        if self._future is None:
            raise RustflowError(f"TaskFuture `{self.task_name}` has not been scheduled yet")
        return self._future

    def result(self, timeout: Optional[float] = None) -> Any:
        return self._require_future().result(timeout=timeout)

    def wait(self, timeout: Optional[float] = None) -> TaskFuture:
        self._require_future().result(timeout=timeout)
        return self

    def done(self) -> bool:
        return self._require_future().done()


@dataclass
class FlowRunContext:
    session: Any
    flow_run_id: str
    root_flow_run_id: str = ""
    api_url: str = "http://127.0.0.1:4200"
    api_key: Optional[str] = None
    workspace: Optional[str] = None
    result_store: Any = None
    executor: Optional[ThreadPoolExecutor] = None
    attached_execution: Optional[str] = None
    _pending_submissions: int = field(default=0, init=False, repr=False, compare=False)
    _drained: Condition = field(default_factory=Condition, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if not self.root_flow_run_id:
            self.root_flow_run_id = self.flow_run_id

    def _track_submission(self, future: Future[Any]) -> None:
        # Include tasks still waiting for their last upstream dependency. They
        # have a future but have not yet entered the executor's work queue.
        with self._drained:
            self._pending_submissions += 1
        future.add_done_callback(self._submission_done)

    def _submission_done(self, future: Future[Any]) -> None:
        with self._drained:
            self._pending_submissions -= 1
            if not self._pending_submissions:
                self._drained.notify_all()

    def _shutdown_executor(self) -> None:
        with self._drained:
            self._drained.wait_for(lambda: not self._pending_submissions)
        if self.executor is not None:
            self.executor.shutdown(wait=True)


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

    def debug(self, message: str) -> None:
        self._session.emit_log("DEBUG", self._logger_name, str(message), self._task_run_id)

    def info(self, message: str) -> None:
        self._session.emit_log("INFO", self._logger_name, str(message), self._task_run_id)

    def warning(self, message: str) -> None:
        self._session.emit_log("WARN", self._logger_name, str(message), self._task_run_id)

    warn = warning

    def error(self, message: str) -> None:
        self._session.emit_log("ERROR", self._logger_name, str(message), self._task_run_id)


_current_flow: ContextVar[Optional[FlowRunContext]] = ContextVar("rustflow_current_flow", default=None)
_current_task: ContextVar[Optional[TaskRunContext]] = ContextVar("rustflow_current_task", default=None)
_pending_task_meta: ContextVar[Optional[tuple[list[str], Optional[TaskFuture]]]] = ContextVar(
    "rustflow_pending_task_meta", default=None
)
# Tuple: (attach_flow_run_id, api_url, api_key, parameters_json, workspace)
_attach_flow_override: ContextVar[
    Optional[tuple[Optional[str], str, Optional[str], Optional[str], Optional[str]]]
] = ContextVar("rustflow_attach_flow_override", default=None)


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
