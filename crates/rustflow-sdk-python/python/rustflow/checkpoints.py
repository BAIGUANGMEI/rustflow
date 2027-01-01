"""Optimistic, persistent checkpoints shared across worker processes."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any

from .exceptions import RustflowError
from .variables import _request_json, _resolve_endpoint

_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,159}")


class CheckpointConflict(RustflowError):
    """Another writer has committed a different revision."""


@dataclass(frozen=True)
class Checkpoint:
    """A committed revision. Its value can be JSON null (Python None)."""

    revision: int
    updated_at_ms: int
    value: Any = field(repr=False)


def _identifier(key: str) -> str:
    if not isinstance(key, str) or not _KEY.fullmatch(key):
        raise ValueError("checkpoint IDs must match [A-Za-z0-9][A-Za-z0-9._:-]{0,159}")
    return key


def _validate_json(value: Any) -> None:
    """Reject lossy Python conversions before committing a recovery record."""
    def validate(item: Any) -> None:
        if item is None or type(item) in (str, bool, float):
            return
        if type(item) is int and -(2**63) <= item < 2**64:
            return
        if type(item) is list:
            for child in item:
                validate(child)
            return
        if type(item) is dict and all(type(k) is str for k in item):
            for child in item.values():
                validate(child)
            return
        raise ValueError("checkpoint values must use JSON types and 64-bit integers")

    try:
        json.dumps(value, allow_nan=False, ensure_ascii=False).encode("utf-8")
        validate(value)
    except (RecursionError, TypeError, ValueError) as exc:
        raise ValueError("invalid checkpoint JSON value") from exc


class Checkpoints:
    """Access one logical execution. Reuse its ID only when resuming the same work."""

    def __init__(self, execution_id: str, *, api_url: str | None = None,
                 api_key: str | None = None, workspace: str | None = None):
        self.execution_id = _identifier(execution_id)
        self._url, self._token, self._workspace = _resolve_endpoint(api_url, api_key, workspace)

    def _request(self, step: str, body: dict[str, Any] | None) -> Checkpoint | None:
        path = f"{self._url}/api/v1/checkpoints/{self.execution_id}/{_identifier(step)}"
        try:
            status, data = _request_json("GET" if body is None else "PUT", path,
                                         self._token, body, self._workspace)
        except (OSError, ValueError) as exc:
            raise RustflowError("checkpoint transport failure; verify the stored revision") from exc
        if status == 409:
            raise CheckpointConflict("checkpoint revision changed")
        # An unknown route on an older server must never authorize re-execution.
        if status == 404 and body is None and data == {"error": f"checkpoint not found: {step}"}:
            return None
        if (status != 200 or not isinstance(data, dict) or "value" not in data
                or type(data.get("revision")) is not int or data["revision"] < 1
                or type(data.get("updated_at_ms")) is not int):
            raise RustflowError(f"checkpoint request failed or invalid response (HTTP {status})")
        return Checkpoint(data["revision"], data["updated_at_ms"], data["value"])

    def load(self, step: str) -> Checkpoint | None:
        """Return None only for an absent step."""
        return self._request(step, None)

    def save(self, step: str, value: Any, *, expected_revision: int = 0) -> Checkpoint:
        """Create a checkpoint or conditionally replace an observed revision."""
        if type(expected_revision) is not int or not 0 <= expected_revision < 2**63 - 1:
            raise ValueError("expected_revision must be a non-negative revision")
        _validate_json(value)
        record = self._request(step, {"expected_revision": expected_revision, "value": value})
        if record is None or record.revision != expected_revision + 1:
            raise RustflowError("unexpected checkpoint write revision")
        return record
