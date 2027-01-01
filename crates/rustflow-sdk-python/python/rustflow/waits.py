"""Durable, execution-scoped waits. No local clock is used to decide readiness."""

from __future__ import annotations

import asyncio
import math
import time
from dataclasses import dataclass
from typing import Any

from .checkpoints import _identifier
from .context import _current_flow
from .exceptions import FlowCancelledError, RustflowError
from .variables import _request_json, _resolve_endpoint


class WaitConflict(RustflowError):
    """A different wait definition or result already exists under the same key."""


@dataclass(frozen=True)
class Wait:
    status: str
    created_ms: int
    deadline_ms: int | None
    remaining_ms: int | None
    spec: dict[str, Any]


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
                 api_key: str | None = None, workspace: str | None = None):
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

    def _wait(self, key: str, record: Wait) -> Wait:
        while record.status == "waiting":
            _check_cancelled()
            time.sleep(_delay(record))
            record = self.get(key)
        _check_cancelled()
        return record

    async def _wait_async(self, key: str, record: Wait) -> Wait:
        while record.status == "waiting":
            _check_cancelled()
            await asyncio.sleep(_delay(record))
            record = await asyncio.to_thread(self.get, key)
        _check_cancelled()
        return record

    def sleep(self, key: str, seconds: float) -> None:
        if self._wait(key, self.timer(key, seconds)).status != "elapsed":
            raise RustflowError("unexpected timer outcome")

    async def sleep_async(self, key: str, seconds: float) -> None:
        record = await asyncio.to_thread(self.timer, key, seconds)
        if (await self._wait_async(key, record)).status != "elapsed":
            raise RustflowError("unexpected timer outcome")
