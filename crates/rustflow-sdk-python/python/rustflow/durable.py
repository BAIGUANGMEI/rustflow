"""Recover completed steps at explicit, versioned execution boundaries."""

from __future__ import annotations

import hashlib
import inspect
import json
from typing import Any, Awaitable, Callable, TypeVar

from .checkpoints import Checkpoint, Checkpoints, _identifier, _validate_json
from .decorators import _native_step
from .exceptions import RustflowError
from .waits import Waits

_T = TypeVar("_T")
_KIND = "rustflow.step.v1"


class StepInDoubt(RustflowError):
    """A prior intent exists, but the operation's outcome is not yet confirmed."""

    def __init__(self, step: str, revision: int):
        self.step = step
        self.revision = revision
        super().__init__(f"step {step!r} at revision {revision} needs reconciliation")


class StepMismatch(RustflowError):
    """The key was reused with different inputs, code version or record format."""


def _fingerprint(args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
    inputs = [list(args), kwargs]
    _validate_json(inputs)
    canonical = json.dumps(inputs, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class DurableExecution:
    """One stable ID per logical run, one explicit version per compatible definition.

    Do not reuse step names for distinct operations. External effects require
    reconciliation when a worker dies after claiming a step.
    """

    def __init__(self, execution_id: str, *, version: str, api_url: str | None = None,
                 api_key: str | None = None, workspace: str | None = None,
                 suspend_on_wait: bool = False):
        self.version = _identifier(version)
        self.checkpoints = Checkpoints(execution_id, api_url=api_url,
                                       api_key=api_key, workspace=workspace)
        self.waits = Waits(execution_id, version=version, api_url=api_url,
                           api_key=api_key, workspace=workspace, suspend=suspend_on_wait)

    def _read(self, step: str) -> Checkpoint | None:
        record = self.checkpoints.load(step)
        if record is None:
            return None
        data = record.value
        if (not isinstance(data, dict) or data.get("kind") != _KIND
                or data.get("version") != self.version
                or not isinstance(data.get("inputs"), str)
                or data.get("state") not in ("pending", "completed", "retry")
                or (data["state"] == "completed") != ("result" in data)):
            raise StepMismatch(f"incompatible checkpoint for {step!r}")
        return record

    def _begin(self, step: str, inputs: str) -> Checkpoint:
        record = self._read(step)
        if record is not None:
            data = record.value
            if data["inputs"] != inputs:
                raise StepMismatch(f"step {step!r} inputs changed")
            if data["state"] == "completed":
                return record
            if data["state"] == "pending":
                raise StepInDoubt(step, record.revision)
        intent = {"kind": _KIND, "version": self.version, "inputs": inputs, "state": "pending"}
        return self.checkpoints.save(step, intent, expected_revision=record.revision if record else 0)

    def _commit(self, step: str, pending: Checkpoint, result: _T) -> _T:
        self.checkpoints.save(step, {**pending.value, "state": "completed", "result": result},
                              expected_revision=pending.revision)
        return result

    def run(self, step: str, operation: Callable[..., _T], /, *args: Any, **kwargs: Any) -> _T:
        """Run a synchronous operation once claimed, or return its committed JSON result."""
        if (not callable(operation) or inspect.iscoroutinefunction(operation)
                or inspect.iscoroutinefunction(getattr(operation, "__call__", None))):
            raise TypeError("run requires a synchronous callable")
        record = self._begin(step, _fingerprint(args, kwargs))
        if record.value["state"] == "completed":
            return record.value["result"]
        return self._commit(step, record, operation(*args, **kwargs))

    async def run_async(self, step: str, operation: Callable[..., Awaitable[_T]], /,
                        *args: Any, **kwargs: Any) -> _T:
        """Await a step while keeping checkpoint I/O off the event loop.

        Cancellation settles any in-flight write before propagating. If the
        operation did not commit, its intent remains pending for reconciliation.
        """
        if not (inspect.iscoroutinefunction(operation)
                or inspect.iscoroutinefunction(getattr(operation, "__call__", None))):
            raise TypeError("run_async requires an async callable")
        inputs = _fingerprint(args, kwargs)
        record = await _native_step(self._begin, step, inputs)
        if record.value["state"] == "completed":
            return record.value["result"]
        result = await operation(*args, **kwargs)
        return await _native_step(self._commit, step, record, result)

    def _pending(self, step: str, revision: int) -> Checkpoint:
        record = self._read(step)
        if (record is None or record.value["state"] != "pending"
                or type(revision) is not int or revision != record.revision):
            raise StepMismatch(f"no matching pending revision for {step!r}")
        return record

    def resolve(self, step: str, result: Any, *, expected_revision: int) -> None:
        """Confirm an externally verified result after the previous writer has stopped."""
        self._commit(step, self._pending(step, expected_revision), result)

    def allow_retry(self, step: str, *, expected_revision: int) -> None:
        """Rearm only after verifying the prior writer stopped and replay is safe."""
        pending = self._pending(step, expected_revision)
        self.checkpoints.save(step, {**pending.value, "state": "retry"},
                              expected_revision=expected_revision)
