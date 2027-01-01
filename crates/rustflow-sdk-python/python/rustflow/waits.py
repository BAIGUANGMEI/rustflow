"""Durable, execution-scoped waits. No local clock is used to decide readiness."""

from __future__ import annotations

import asyncio
import math
import time
from dataclasses import dataclass
from typing import Any

from .checkpoints import _identifier, _validate_json
from .context import _current_flow, get_task_context
from .exceptions import FlowCancelledError, RustflowError
from .variables import _request_json, _resolve_endpoint


class _SuspendFlow(BaseException):
    """Internal flow control caught only by the root flow wrapper."""

    def __init__(self, key: str):
        self.key = key


class WaitConflict(RustflowError):
    """A different wait definition or result already exists under the same key."""


class WaitTimeout(RustflowError):
    """No outcome was accepted before the stored deadline."""


@dataclass(frozen=True)
class Wait:
    status: str
    created_ms: int
    deadline_ms: int | None
    remaining_ms: int | None
    spec: dict[str, Any]
    outcome: dict[str, Any] | None = None


class WaitCancelled(FlowCancelledError):
    """A recorded operator cancellation, distinct from rejection and expiry."""

    def __init__(self, record: Wait):
        self.record = record
        super().__init__("durable wait cancelled")


class ApprovalRejected(RustflowError):
    """A reviewer rejected the request. Inspect record.outcome for details."""

    def __init__(self, record: Wait):
        self.record = record
        super().__init__("approval was rejected")


def _milliseconds(seconds: float) -> int:
    if (type(seconds) not in (int, float) or not 0 <= seconds <= 315_360_000):
        raise ValueError("expected a duration between zero and 3650 days")
    return math.ceil(seconds * 1000)


def _check_cancelled() -> None:
    context = _current_flow.get()
    if context is not None and context.session.is_cancelled():
        raise FlowCancelledError("flow cancelled during a durable wait")


def _delay(wait: Wait) -> float:
    return 1.0 if wait.remaining_ms is None else min(1.0, max(.01, wait.remaining_ms / 1000))


class Waits:
    """Wait records shared by all attempts of a versioned logical execution."""

    def __init__(self, execution_id: str, *, version: str, api_url: str | None = None,
                 api_key: str | None = None, workspace: str | None = None,
                 suspend: bool = False):
        if type(suspend) is not bool:
            raise TypeError("suspend must be a boolean")
        self._suspend = suspend
        self.execution_id = _identifier(execution_id)
        self.version = _identifier(version)
        self._url, self._token, self._workspace = _resolve_endpoint(api_url, api_key, workspace)

    def _request(self, method: str, key: str, body: dict | None = None, suffix: str = "") -> Wait:
        url = f"{self._url}/api/v1/waits/{self.execution_id}/{_identifier(key)}{suffix}"
        try:
            status, data = _request_json(method, url, self._token, body, self._workspace)
        except (OSError, ValueError) as exc:
            raise RustflowError("wait transport failure, check the stored result") from exc
        if status == 409:
            raise WaitConflict("conflicting wait definition or outcome")
        if status != 200 or not isinstance(data, dict):
            raise RustflowError(f"wait request failed (HTTP {status})")
        if not isinstance(data.get("spec"), dict) or data["spec"].get("version") != self.version:
            raise WaitConflict("incompatible wait version")
        try:
            return Wait(**data)
        except TypeError as exc:
            raise RustflowError("invalid wait response") from exc

    def get(self, key: str) -> Wait:
        """Inspect a wait without blocking or registering it."""
        return self._request("GET", key)

    def timer(self, key: str, seconds: float) -> Wait:
        """Register once and return immediately, preserving the original deadline."""
        return self._request("PUT", key, {"kind": "timer", "version": self.version,
                                          "timeout_ms": _milliseconds(seconds)})

    def cancel(self, key: str, *, reason: str, request_id: str) -> Wait:
        """Cancel an unresolved wait across all attempts of this execution."""
        if not isinstance(reason, str) or not reason.strip() or len(reason.encode("utf8")) > 4096:
            raise ValueError("expected a cancellation reason of 1 to 4096 UTF-8 bytes")
        return self._request("POST", key, {"version": self.version, "reason": reason,
                                           "request_id": _identifier(request_id)}, "/cancel")

    def _before_wait(self, key: str) -> None:
        _check_cancelled()
        if self._suspend:
            ctx = _current_flow.get()
            if (ctx is None or ctx.attached_execution != self.execution_id
                    or ctx.api_url.rstrip("/") != self._url.rstrip("/") or get_task_context() is not None):
                raise RustflowError("suspension requires a deployed root flow with matching execution_id")
            raise _SuspendFlow(key)

    def _wait(self, key: str, record: Wait) -> Wait:
        while record.status == "waiting":
            self._before_wait(key)
            time.sleep(_delay(record))
            record = self.get(key)
        _check_cancelled()
        if record.status == "cancelled":
            raise WaitCancelled(record)
        return record

    async def _wait_async(self, key: str, record: Wait) -> Wait:
        while record.status == "waiting":
            self._before_wait(key)
            await asyncio.sleep(_delay(record))
            record = await asyncio.to_thread(self.get, key)
        _check_cancelled()
        if record.status == "cancelled":
            raise WaitCancelled(record)
        return record

    def sleep(self, key: str, seconds: float) -> None:
        if self._wait(key, self.timer(key, seconds)).status != "elapsed":
            raise RustflowError("unexpected timer outcome")

    async def sleep_async(self, key: str, seconds: float) -> None:
        record = await asyncio.to_thread(self.timer, key, seconds)
        if (await self._wait_async(key, record)).status != "elapsed":
            raise RustflowError("unexpected timer outcome")

    def open_signal(self, key: str, *, timeout: float | None = None) -> Wait:
        """Open one mailbox before producers can write, optionally with a deadline."""
        duration = None if timeout is None else _milliseconds(timeout)
        return self._request("PUT", key, {"kind": "signal", "version": self.version,
                                          "timeout_ms": duration})

    def send_signal(self, key: str, value: Any, *, request_id: str) -> Wait:
        """Retry safely with the same identity, request ID and JSON value."""
        _validate_json(value)
        return self._request("POST", key, {"version": self.version, "value": value,
                                           "request_id": _identifier(request_id)}, "/signal")

    @staticmethod
    def _signal_value(record: Wait) -> Any:
        if record.status == "timed_out":
            raise WaitTimeout("signal wait expired")
        if record.status != "signalled" or record.outcome is None or "value" not in record.outcome:
            raise RustflowError("unexpected signal outcome")
        return record.outcome["value"]

    def wait_signal(self, key: str, *, timeout: float | None = None) -> Any:
        return self._signal_value(self._wait(key, self.open_signal(key, timeout=timeout)))

    async def wait_signal_async(self, key: str, *, timeout: float | None = None) -> Any:
        record = await asyncio.to_thread(self.open_signal, key, timeout=timeout)
        return self._signal_value(await self._wait_async(key, record))

    def request_approval(self, key: str, prompt: str, *, timeout: float | None = None) -> Wait:
        """Persist a review request and return its current status without blocking."""
        if not isinstance(prompt, str) or not prompt.strip() or len(prompt.encode("utf8")) > 4096:
            raise ValueError("approval requires a prompt of 1 to 4096 UTF-8 bytes")
        duration = None if timeout is None else _milliseconds(timeout)
        return self._request("PUT", key, {"kind": "approval", "version": self.version,
                                          "prompt": prompt, "timeout_ms": duration})

    def decide(self, key: str, *, approve: bool, request_id: str,
               comment: str | None = None) -> Wait:
        """The server determines the reviewer from the authenticated principal."""
        if type(approve) is not bool:
            raise TypeError("approval requires a boolean")
        if comment is not None and (not isinstance(comment, str) or len(comment.encode("utf8")) > 4096):
            raise ValueError("approval comments must fit in 4096 UTF-8 bytes")
        return self._request("POST", key, {"version": self.version, "approve": approve,
                                           "request_id": _identifier(request_id),
                                           "comment": comment}, "/decision")

    @staticmethod
    def _approved(record: Wait) -> Wait:
        if record.status == "timed_out":
            raise WaitTimeout("approval deadline expired")
        if record.status == "rejected":
            raise ApprovalRejected(record)
        if record.status != "approved" or record.outcome is None:
            raise RustflowError("unexpected approval outcome")
        return record

    def wait_approval(self, key: str, prompt: str, *, timeout: float | None = None) -> Wait:
        record = self.request_approval(key, prompt, timeout=timeout)
        return self._approved(self._wait(key, record))

    async def wait_approval_async(self, key: str, prompt: str, *, timeout: float | None = None) -> Wait:
        record = await asyncio.to_thread(self.request_approval, key, prompt, timeout=timeout)
        return self._approved(await self._wait_async(key, record))
