"""Prefect-style @flow and @task decorators backed by the Rust rustflow._native core."""

from __future__ import annotations

import functools
import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Callable, Optional, TypeVar

from . import _native
from .context import (
    CachedResult,
    FlowRunContext,
    TaskRunContext,
    _current_flow,
    _current_task,
)
from .exceptions import FlowCancelledError, RustflowError, TaskAbortedError

F = TypeVar("F", bound=Callable[..., Any])

DEFAULT_API_URL = "http://127.0.0.1:4200"


def _parse_wait_seconds(scheduled_time: Optional[str], fallback: float) -> float:
    if not scheduled_time:
        return fallback
    try:
        normalized = scheduled_time.replace("Z", "+00:00")
        target = datetime.fromisoformat(normalized)
        if target.tzinfo is None:
            target = target.replace(tzinfo=timezone.utc)
        delta = (target - datetime.now(timezone.utc)).total_seconds()
        return max(0.0, delta)
    except ValueError:
        return fallback


def flow(
    name: Optional[str] = None,
    namespace: str = "default",
    api_url: Optional[str] = None,
) -> Callable[[F], F]:
    """Marks a Python function as an orchestrated rustflow flow."""

    def decorator(fn: F) -> F:
        flow_name = name or fn.__name__

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            endpoint = api_url or os.environ.get("RUSTFLOW_API_URL") or DEFAULT_API_URL
            attach_id = os.environ.get("RUSTFLOW_FLOW_RUN_ID")
            parameters_json = os.environ.get("RUSTFLOW_FLOW_RUN_PARAMETERS") or json.dumps(
                kwargs, default=str
            )

            session = _native.NativeFlowSession.start(
                endpoint=endpoint,
                namespace=namespace,
                flow_name=flow_name,
                run_name=f"{flow_name}-run",
                parameters_json=parameters_json,
                attach_flow_run_id=attach_id,
            )
            flow_ctx = FlowRunContext(session=session, flow_run_id=session.flow_run_id)
            token = _current_flow.set(flow_ctx)

            try:
                result = fn(*args, **kwargs)
            except FlowCancelledError as exc:
                session.finish("cancelled", str(exc))
                raise
            except BaseException as exc:
                if session.is_cancelled():
                    session.finish("cancelled", str(exc))
                else:
                    session.finish("failed", str(exc))
                raise
            else:
                if session.is_cancelled():
                    session.finish("cancelled", "cancelled during execution")
                    raise FlowCancelledError("flow run was cancelled")
                session.finish("completed", None)
                return result
            finally:
                _current_flow.reset(token)

        return wrapper  # type: ignore[return-value]

    return decorator


def task(
    name: Optional[str] = None,
    retries: int = 0,
    retry_delay_seconds: float = 0.5,
    cache_key: Optional[str] = None,
    concurrency_tag: Optional[str] = None,
    concurrency_slots: int = 1,
    concurrency_ttl_seconds: float = 30.0,
    concurrency_retry_after_seconds: float = 0.05,
) -> Callable[[F], F]:
    """Marks a Python function as an orchestrated rustflow task."""

    def decorator(fn: F) -> F:
        task_name = name or fn.__name__

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            flow_ctx = _current_flow.get()
            if flow_ctx is None:
                raise RustflowError(
                    f"@task `{task_name}` must be invoked inside an active @flow"
                )
            session = flow_ctx.session
            if session.is_cancelled():
                raise FlowCancelledError("flow run cancelled before task start")

            task_run_id, version = session.create_task_run(
                task_key=task_name,
                name=task_name,
                cache_key=cache_key,
            )
            attempt = 1

            while True:
                # 1. Negotiate transition into `running`.
                lease_guard = None
                while True:
                    details: dict[str, Any] = {"attempt": attempt}
                    if concurrency_tag:
                        details["concurrency_tag"] = concurrency_tag
                        details["concurrency_slots"] = max(1, concurrency_slots)
                        details["concurrency_ttl_ms"] = max(
                            100, int(concurrency_ttl_seconds * 1000)
                        )
                        details["concurrency_retry_after_ms"] = max(
                            10, int(concurrency_retry_after_seconds * 1000)
                        )

                    raw = session.propose_task_state(
                        task_run_id=task_run_id,
                        expected_version=version,
                        state_type="running",
                        message=None,
                        data_ref=None,
                        details_json=json.dumps(details),
                    )
                    resp = json.loads(raw)
                    decision = resp["decision"]
                    kind = decision["decision"]

                    if kind == "accept":
                        version = resp["new_version"]
                        accepted_details = decision["state"].get("details") or {}
                        lease_id = accepted_details.get("lease_id")
                        if lease_id:
                            ttl_ms = int(
                                accepted_details.get(
                                    "lease_ttl_ms", max(100, int(concurrency_ttl_seconds * 1000))
                                )
                            )
                            lease_guard = session.start_lease_guard(lease_id, ttl_ms)
                        break

                    if (
                        kind == "reject"
                        and decision["replacement"]["state_type"] == "completed"
                    ):
                        return CachedResult(
                            data_ref=decision["replacement"].get("data_ref") or ""
                        )

                    if kind == "delay":
                        if session.is_cancelled():
                            raise FlowCancelledError("cancelled while awaiting concurrency slot")
                        wait_s = max(0.01, decision["retry_after_ms"] / 1000.0)
                        time.sleep(wait_s)
                        continue

                    if kind == "abort":
                        raise TaskAbortedError(decision["reason"])

                    raise RustflowError(f"unexpected transition decision: {decision}")

                # 2. Execute Python task body while holding context and optional lease guard.
                task_ctx = TaskRunContext(
                    session=session,
                    task_run_id=task_run_id,
                    task_name=task_name,
                    attempt=attempt,
                )
                task_token = _current_task.set(task_ctx)
                try:
                    value = fn(*args, **kwargs)
                except BaseException as exc:
                    _current_task.reset(task_token)
                    if lease_guard is not None:
                        lease_guard.release()
                        lease_guard = None

                    fail_details = {
                        "max_retries": max(0, retries),
                        "retry_delay_ms": max(10, int(retry_delay_seconds * 1000)),
                        "attempt": attempt,
                    }
                    raw = session.propose_task_state(
                        task_run_id=task_run_id,
                        expected_version=version,
                        state_type="failed",
                        message=str(exc),
                        data_ref=None,
                        details_json=json.dumps(fail_details),
                    )
                    resp = json.loads(raw)
                    decision = resp["decision"]
                    version = resp["new_version"]
                    kind = decision["decision"]

                    if (
                        kind == "reject"
                        and decision["replacement"]["state_type"] == "awaiting_retry"
                    ):
                        if session.is_cancelled():
                            raise FlowCancelledError("cancelled while awaiting retry") from exc
                        wait_s = _parse_wait_seconds(
                            decision["replacement"].get("scheduled_time"),
                            retry_delay_seconds,
                        )
                        time.sleep(wait_s)
                        next_details = decision["replacement"].get("details") or {}
                        attempt = int(next_details.get("next_attempt", attempt + 1))
                        continue

                    if kind == "abort":
                        raise TaskAbortedError(decision["reason"]) from exc
                    raise
                else:
                    _current_task.reset(task_token)
                    if lease_guard is not None:
                        lease_guard.release()
                        lease_guard = None

                    raw = session.propose_task_state(
                        task_run_id=task_run_id,
                        expected_version=version,
                        state_type="completed",
                        message=None,
                        data_ref=task_ctx.data_ref,
                        details_json="{}",
                    )
                    resp = json.loads(raw)
                    decision = resp["decision"]
                    if decision["decision"] == "abort":
                        raise TaskAbortedError(decision["reason"])
                    return value

        return wrapper  # type: ignore[return-value]

    return decorator
