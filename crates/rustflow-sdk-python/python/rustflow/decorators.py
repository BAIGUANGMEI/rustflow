"""Prefect-style @flow and @task decorators backed by the Rust rustflow._native core.

Supports synchronous and `async def` functions, concurrent `.submit()` / `.map()`,
subflow lineage propagation, pluggable ResultStore caching, `parameter_schema`
introspection, and `flow.serve(...)` deployment loops.
"""

from __future__ import annotations

import asyncio
import contextvars
import enum
import functools
import inspect
import json
import os
import threading
import time
import types
import typing
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Optional, TypeVar

from . import _native
from .context import (
    CachedResult,
    FlowRunContext,
    TaskFuture,
    TaskRunContext,
    _current_flow,
    _current_task,
    _pending_task_meta,
)
from .exceptions import FlowCancelledError, RustflowError, TaskAbortedError
from .results import LocalResultStore, ResultStore, default_result_store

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


def _annotation_to_schema(ann: Any, defs: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    origin = typing.get_origin(ann)
    if ann is type(None):
        return {"type": "null"}
    if ann is str:
        return {"type": "string"}
    if ann is bool:
        return {"type": "boolean"}
    if ann is int:
        return {"type": "integer"}
    if ann is float:
        return {"type": "number"}
    if ann is list or origin is list:
        args = typing.get_args(ann)
        schema: dict[str, Any] = {"type": "array"}
        if args:
            item_schema = _annotation_to_schema(args[0], defs)
            if item_schema:
                schema["items"] = item_schema
        return schema
    if ann is dict or origin is dict:
        return {"type": "object"}
    if origin is typing.Literal:
        values = list(typing.get_args(ann))
        if values:
            base_type = None
            if all(isinstance(v, bool) for v in values):
                base_type = "boolean"
            elif all(isinstance(v, int) and not isinstance(v, bool) for v in values):
                base_type = "integer"
            elif all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in values):
                base_type = "number"
            elif all(isinstance(v, str) for v in values):
                base_type = "string"
            lit_schema: dict[str, Any] = {"enum": values}
            if base_type:
                lit_schema["type"] = base_type
            return lit_schema
        return {}
    if isinstance(ann, type) and issubclass(ann, enum.Enum):
        values = [member.value for member in ann]
        enum_schema: dict[str, Any] = {"enum": values}
        if values and all(isinstance(v, str) for v in values):
            enum_schema["type"] = "string"
        elif values and all(isinstance(v, int) and not isinstance(v, bool) for v in values):
            enum_schema["type"] = "integer"
        return enum_schema
    if hasattr(ann, "model_json_schema") and callable(ann.model_json_schema):
        try:
            model_schema = ann.model_json_schema()
            if isinstance(model_schema, dict):
                sub_defs = model_schema.pop("$defs", None)
                if defs is not None and isinstance(sub_defs, dict):
                    for k, v in sub_defs.items():
                        defs.setdefault(k, v)
                if defs is not None:
                    def_name = getattr(ann, "__name__", None)
                    if def_name:
                        defs[def_name] = model_schema
                        return {"$ref": f"#/$defs/{def_name}"}
                return model_schema
        except Exception:
            return {"type": "object"}
    if origin is typing.Union or isinstance(ann, types.UnionType):
        variants = [_annotation_to_schema(a, defs) for a in typing.get_args(ann)]
        variants = [v for v in variants if v]
        if len(variants) == 1:
            return variants[0]
        if len(variants) > 1:
            return {"anyOf": variants}
    return {}


def build_parameter_schema(fn: Callable[..., Any]) -> dict[str, Any]:
    """Generates a JSON Schema object describing a flow function's parameters."""
    target_fn = inspect.unwrap(fn)
    sig = inspect.signature(target_fn)
    try:
        hints = typing.get_type_hints(target_fn)
    except Exception:
        hints = {}

    defs: dict[str, Any] = {}
    properties: dict[str, Any] = {}
    required: list[str] = []

    for param_name, param in sig.parameters.items():
        if param.kind in (
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        ):
            continue
        ann = hints.get(param_name, param.annotation)
        prop: dict[str, Any] = (
            _annotation_to_schema(ann, defs)
            if ann is not inspect.Parameter.empty
            else {}
        )
        allows_null = (
            prop.get("type") == "null"
            or any(
                isinstance(v, dict) and v.get("type") == "null"
                for v in prop.get("anyOf", [])
            )
        )
        if param.default is inspect.Parameter.empty:
            if not allows_null:
                required.append(param_name)
        else:
            if isinstance(param.default, (str, int, float, bool, list, dict)) or param.default is None:
                prop["default"] = param.default
        if "type" not in prop and "anyOf" not in prop and "$ref" not in prop and param.default is not inspect.Parameter.empty:
            if isinstance(param.default, bool):
                prop["type"] = "boolean"
            elif isinstance(param.default, int):
                prop["type"] = "integer"
            elif isinstance(param.default, float):
                prop["type"] = "number"
            elif isinstance(param.default, str):
                prop["type"] = "string"
            elif isinstance(param.default, list):
                prop["type"] = "array"
            elif isinstance(param.default, dict):
                prop["type"] = "object"
        properties[param_name] = prop

    schema: dict[str, Any] = {
        "type": "object",
        "properties": properties,
    }
    if defs:
        schema["$defs"] = defs
    if required:
        schema["required"] = required
    return schema


def _collect_upstream_futures(value: Any, out: list[TaskFuture]) -> None:
    if isinstance(value, TaskFuture):
        out.append(value)
    elif isinstance(value, (list, tuple, set)):
        for item in value:
            _collect_upstream_futures(item, out)
    elif isinstance(value, dict):
        for item in value.values():
            _collect_upstream_futures(item, out)


def _resolve_futures(value: Any) -> Any:
    if isinstance(value, TaskFuture):
        return value.result()
    if isinstance(value, list):
        return [_resolve_futures(v) for v in value]
    if isinstance(value, tuple):
        return tuple(_resolve_futures(v) for v in value)
    if isinstance(value, dict):
        return {k: _resolve_futures(v) for k, v in value.items()}
    return value


def _try_hydrate_cache(data_ref: str, store: Optional[ResultStore]) -> Any:
    if not data_ref:
        return CachedResult(data_ref="")
    if store is not None and store.supports(data_ref):
        return store.get(data_ref)
    if data_ref.startswith("file://"):
        return LocalResultStore(os.path.join(os.path.expanduser("~"), ".rustflow_cache")).get(
            data_ref
        )
    return CachedResult(data_ref=data_ref)


def _http_json(
    method: str,
    url: str,
    api_key: Optional[str],
    body: Optional[dict[str, Any]] = None,
) -> tuple[int, Any]:
    headers: dict[str, str] = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    data = None
    if body is not None:
        data = json.dumps(body, default=str).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        raise RustflowError(f"HTTP {method} {url} failed ({exc.code}): {raw}") from exc


def _start_session(
    flow_name: str,
    namespace: str,
    api_url: Optional[str],
    api_key: Optional[str],
    kwargs: dict[str, Any],
    result_store: Optional[ResultStore],
    max_workers: int,
) -> tuple[Any, FlowRunContext, contextvars.Token[Optional[FlowRunContext]], ThreadPoolExecutor]:
    endpoint = api_url or os.environ.get("RUSTFLOW_API_URL") or DEFAULT_API_URL
    token = api_key if api_key is not None else os.environ.get("RUSTFLOW_API_KEY")
    parent_flow = _current_flow.get()
    parent_task = _current_task.get()

    if parent_flow is not None:
        attach_id = None
        parent_task_run_id = parent_task.task_run_id if parent_task is not None else None
        root_flow_run_id = parent_flow.root_flow_run_id
        parameters_json = json.dumps(kwargs, default=str)
    else:
        attach_id = os.environ.get("RUSTFLOW_FLOW_RUN_ID")
        parent_task_run_id = None
        root_flow_run_id = None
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
        parent_task_run_id=parent_task_run_id,
        root_flow_run_id=root_flow_run_id,
        api_key=(token.strip() if token and token.strip() else None),
    )

    resolved_store = (
        result_store
        or (parent_flow.result_store if parent_flow is not None else None)
        or default_result_store()
    )
    executor = ThreadPoolExecutor(max_workers=max(1, max_workers))
    flow_ctx = FlowRunContext(
        session=session,
        flow_run_id=session.flow_run_id,
        root_flow_run_id=root_flow_run_id or session.flow_run_id,
        api_url=endpoint,
        api_key=(token.strip() if token and token.strip() else None),
        result_store=resolved_store,
        executor=executor,
    )
    ctx_token = _current_flow.set(flow_ctx)
    return session, flow_ctx, ctx_token, executor


def flow(
    name: Optional[str] = None,
    namespace: str = "default",
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    result_store: Optional[ResultStore] = None,
    max_workers: int = 8,
) -> Callable[[F], F]:
    """Marks a sync or async Python function as an orchestrated rustflow flow."""

    def decorator(fn: F) -> F:
        flow_name = name or fn.__name__
        param_schema = build_parameter_schema(fn)

        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                session, _ctx, ctx_token, executor = _start_session(
                    flow_name, namespace, api_url, api_key, kwargs, result_store, max_workers
                )
                try:
                    result = await fn(*args, **kwargs)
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
                    executor.shutdown(wait=True)
                    _current_flow.reset(ctx_token)

            wrapper: Any = async_wrapper
        else:

            @functools.wraps(fn)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                session, _ctx, ctx_token, executor = _start_session(
                    flow_name, namespace, api_url, api_key, kwargs, result_store, max_workers
                )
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
                    executor.shutdown(wait=True)
                    _current_flow.reset(ctx_token)

            wrapper = sync_wrapper

        def serve(
            deployment_name: str,
            *,
            cron: Optional[str] = None,
            interval: Optional[int] = None,
            rrule: Optional[str] = None,
            schedules: Optional[list[dict[str, Any]]] = None,
            timezone_name: str = "UTC",
            parameters: Optional[dict[str, Any]] = None,
            work_pool: Optional[str] = None,
            work_queue: Optional[str] = None,
            concurrency_limit: Optional[int] = None,
            collision_strategy: str = "enqueue",
            poll_interval: float = 0.5,
            serve_api_url: Optional[str] = None,
            serve_api_key: Optional[str] = None,
            stop_event: Optional[threading.Event] = None,
            max_runs: Optional[int] = None,
        ) -> int:
            """Registers this flow as a deployment (with parameter_schema) and executes runs in-process."""
            endpoint = (
                serve_api_url
                or api_url
                or os.environ.get("RUSTFLOW_API_URL")
                or DEFAULT_API_URL
            ).rstrip("/")
            token = (
                serve_api_key
                if serve_api_key is not None
                else (api_key if api_key is not None else os.environ.get("RUSTFLOW_API_KEY"))
            )
            token = token.strip() if token and token.strip() else None

            # Ensure flow exists by finding/upserting via HTTP or native client.
            tmp_session = _native.NativeFlowSession.start(
                endpoint=endpoint,
                namespace=namespace,
                flow_name=flow_name,
                run_name=f"{flow_name}-serve-bootstrap",
                parameters_json="{}",
                api_key=token,
            )
            # Immediately mark bootstrap run completed or fetch flow_id via /api/v1/flows.
            tmp_session.finish("completed", "serve bootstrap")

            _, flows_resp = _http_json("GET", f"{endpoint}/api/v1/flows?limit=200", token)
            matched_flow = next(
                (
                    item
                    for item in flows_resp.get("flows", [])
                    if item["namespace"] == namespace and item["name"] == flow_name
                ),
                None,
            )
            if matched_flow is None:
                raise RustflowError(f"failed to locate registered flow {namespace}/{flow_name}")
            flow_id = matched_flow["id"]

            work_pool_id = None
            work_queue_id = None
            if work_pool:
                _, pool_resp = _http_json(
                    "POST",
                    f"{endpoint}/api/v1/work-pools",
                    token,
                    body={
                        "name": work_pool,
                        "pool_type": "process",
                        "base_job_template": {"command": ["python", "-m", "rustflow"]},
                        "paused": False,
                    },
                )
                work_pool_id = pool_resp["work_pool"]["id"]
                if work_queue:
                    _, q_resp = _http_json(
                        "POST",
                        f"{endpoint}/api/v1/work-pools/{work_pool_id}/queues",
                        token,
                        body={"name": work_queue, "priority": 1, "paused": False},
                    )
                    work_queue_id = q_resp["work_queue"]["id"]

            schedule_list: list[dict[str, Any]] = list(schedules) if schedules else []
            schedule: Optional[dict[str, Any]] = None
            if not schedule_list:
                if cron:
                    schedule = {"kind": "cron", "expression": cron, "timezone": timezone_name}
                elif interval is not None:
                    schedule = {"kind": "interval", "seconds": int(interval), "anchor_time": None}
                elif rrule:
                    schedule = {"kind": "rrule", "rrule": rrule, "timezone": timezone_name}
                if schedule is not None:
                    schedule_list = [schedule]
            else:
                schedule = schedule_list[0]

            _, dep_resp = _http_json(
                "POST",
                f"{endpoint}/api/v1/deployments",
                token,
                body={
                    "flow_id": flow_id,
                    "work_pool_id": work_pool_id,
                    "work_queue_id": work_queue_id,
                    "name": deployment_name,
                    "schedule": schedule,
                    "schedules": schedule_list,
                    "parameters": parameters or {},
                    "parameter_schema": param_schema,
                    "concurrency_limit": concurrency_limit,
                    "collision_strategy": collision_strategy,
                    "paused": False,
                },
            )
            deployment_id = dep_resp["deployment"]["id"]

            executed = 0
            seen_ids: set[str] = set()
            try:
                while True:
                    if stop_event is not None and stop_event.is_set():
                        break
                    if max_runs is not None and executed >= max_runs:
                        break

                    _, runs_resp = _http_json(
                        "GET",
                        f"{endpoint}/api/v1/flow-runs?flow_id={flow_id}&state_type=scheduled&limit=50",
                        token,
                    )
                    now_utc = datetime.now(timezone.utc)
                    due_runs = []
                    for item in runs_resp.get("flow_runs", []):
                        if item.get("deployment_id") != deployment_id or item["id"] in seen_ids:
                            continue
                        sched_raw = item.get("scheduled_start_time")
                        if sched_raw:
                            dt = datetime.fromisoformat(sched_raw.replace("Z", "+00:00"))
                            if dt.tzinfo is None:
                                dt = dt.replace(tzinfo=timezone.utc)
                            if dt > now_utc:
                                continue
                        due_runs.append(item)

                    for run_item in due_runs:
                        run_id = run_item["id"]
                        seen_ids.add(run_id)
                        run_params = run_item.get("parameters") or {}
                        prev_api = os.environ.get("RUSTFLOW_API_URL")
                        prev_run = os.environ.get("RUSTFLOW_FLOW_RUN_ID")
                        prev_params = os.environ.get("RUSTFLOW_FLOW_RUN_PARAMETERS")
                        os.environ["RUSTFLOW_API_URL"] = endpoint
                        os.environ["RUSTFLOW_FLOW_RUN_ID"] = run_id
                        os.environ["RUSTFLOW_FLOW_RUN_PARAMETERS"] = json.dumps(run_params)
                        try:
                            if inspect.iscoroutinefunction(fn):
                                asyncio.run(wrapper(**run_params))
                            else:
                                wrapper(**run_params)
                        except BaseException:
                            pass
                        finally:
                            if prev_api is None:
                                os.environ.pop("RUSTFLOW_API_URL", None)
                            else:
                                os.environ["RUSTFLOW_API_URL"] = prev_api
                            if prev_run is None:
                                os.environ.pop("RUSTFLOW_FLOW_RUN_ID", None)
                            else:
                                os.environ["RUSTFLOW_FLOW_RUN_ID"] = prev_run
                            if prev_params is None:
                                os.environ.pop("RUSTFLOW_FLOW_RUN_PARAMETERS", None)
                            else:
                                os.environ["RUSTFLOW_FLOW_RUN_PARAMETERS"] = prev_params
                        executed += 1
                        if max_runs is not None and executed >= max_runs:
                            break

                    if stop_event is not None:
                        stop_event.wait(timeout=poll_interval)
                    else:
                        time.sleep(poll_interval)
            except KeyboardInterrupt:
                pass
            return executed

        wrapper.parameter_schema = param_schema
        wrapper.serve = serve
        return wrapper  # type: ignore[return-value]

    return decorator


def _negotiate_running(
    session: Any,
    task_run_id: str,
    version: int,
    attempt: int,
    concurrency_tag: Optional[str],
    concurrency_slots: int,
    concurrency_ttl_seconds: float,
    concurrency_retry_after_seconds: float,
    result_store: Optional[ResultStore],
) -> tuple[bool, int, Any, Any]:
    """Returns `(should_run, version, lease_guard_or_none, cached_value_if_skipped)`."""
    details: dict[str, Any] = {"attempt": attempt}
    if concurrency_tag:
        details["concurrency_tag"] = concurrency_tag
        details["concurrency_slots"] = max(1, concurrency_slots)
        details["concurrency_ttl_ms"] = max(100, int(concurrency_ttl_seconds * 1000))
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
        lease_guard = None
        if lease_id:
            ttl_ms = int(
                accepted_details.get(
                    "lease_ttl_ms", max(100, int(concurrency_ttl_seconds * 1000))
                )
            )
            lease_guard = session.start_lease_guard(lease_id, ttl_ms)
        return True, version, lease_guard, None

    if kind == "reject" and decision["replacement"]["state_type"] == "completed":
        data_ref = decision["replacement"].get("data_ref") or ""
        return False, resp["new_version"], None, _try_hydrate_cache(data_ref, result_store)

    if kind == "delay":
        wait_s = max(0.01, decision["retry_after_ms"] / 1000.0)
        return False, version, wait_s, "DELAY"

    if kind == "abort":
        raise TaskAbortedError(decision["reason"])

    raise RustflowError(f"unexpected transition decision: {decision}")


def _handle_task_failure(
    session: Any,
    task_run_id: str,
    version: int,
    attempt: int,
    retries: int,
    retry_delay_seconds: float,
    exc: BaseException,
) -> tuple[bool, int, int, float]:
    """Returns `(should_retry, next_version, next_attempt, wait_seconds)`."""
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
    new_version = resp["new_version"]
    kind = decision["decision"]

    if kind == "reject" and decision["replacement"]["state_type"] == "awaiting_retry":
        wait_s = _parse_wait_seconds(
            decision["replacement"].get("scheduled_time"), retry_delay_seconds
        )
        next_details = decision["replacement"].get("details") or {}
        next_attempt = int(next_details.get("next_attempt", attempt + 1))
        return True, new_version, next_attempt, wait_s

    if kind == "abort":
        raise TaskAbortedError(decision["reason"]) from exc
    return False, new_version, attempt, 0.0


def _persist_and_complete(
    session: Any,
    task_run_id: str,
    task_name: str,
    version: int,
    value: Any,
    task_ctx: TaskRunContext,
    cache_key: Optional[str],
    persist_result: bool,
    store: Optional[ResultStore],
) -> None:
    if task_ctx.data_ref is None and store is not None and (persist_result or cache_key):
        storage_key = cache_key or f"{task_name}-{task_run_id}"
        uri = store.put(storage_key, value)
        task_ctx.set_data_ref(uri)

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


def task(
    name: Optional[str] = None,
    retries: int = 0,
    retry_delay_seconds: float = 0.5,
    cache_key: Optional[str] = None,
    persist_result: bool = False,
    result_store: Optional[ResultStore] = None,
    concurrency_tag: Optional[str] = None,
    concurrency_slots: int = 1,
    concurrency_ttl_seconds: float = 30.0,
    concurrency_retry_after_seconds: float = 0.05,
) -> Callable[[F], F]:
    """Marks a sync or async Python function as an orchestrated rustflow task."""

    def decorator(fn: F) -> F:
        task_name = name or fn.__name__

        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                flow_ctx = _current_flow.get()
                if flow_ctx is None:
                    raise RustflowError(
                        f"@task `{task_name}` must be invoked inside an active @flow"
                    )
                session = flow_ctx.session
                if session.is_cancelled():
                    raise FlowCancelledError("flow run cancelled before task start")

                active_store = result_store or flow_ctx.result_store or default_result_store()
                pending_meta = _pending_task_meta.get()
                upstream_ids: list[str] = []
                future_handle: Optional[TaskFuture] = None
                if pending_meta is not None:
                    upstream_ids, future_handle = pending_meta
                    _pending_task_meta.set(None)
                task_run_id, version = session.create_task_run(
                    task_key=task_name,
                    name=task_name,
                    cache_key=cache_key,
                    upstream_task_run_ids=upstream_ids,
                )
                if future_handle is not None:
                    future_handle.task_run_id = task_run_id
                attempt = 1

                while True:
                    lease_guard = None
                    while True:
                        should_run, version, extra, marker = _negotiate_running(
                            session,
                            task_run_id,
                            version,
                            attempt,
                            concurrency_tag,
                            concurrency_slots,
                            concurrency_ttl_seconds,
                            concurrency_retry_after_seconds,
                            active_store,
                        )
                        if should_run:
                            lease_guard = extra
                            break
                        if marker == "DELAY":
                            if session.is_cancelled():
                                raise FlowCancelledError("cancelled while awaiting concurrency slot")
                            await asyncio.sleep(float(extra))
                            continue
                        return marker

                    task_ctx = TaskRunContext(
                        session=session,
                        task_run_id=task_run_id,
                        task_name=task_name,
                        attempt=attempt,
                    )
                    task_token = _current_task.set(task_ctx)
                    try:
                        value = await fn(*args, **kwargs)
                    except BaseException as exc:
                        _current_task.reset(task_token)
                        if lease_guard is not None:
                            lease_guard.release()
                            lease_guard = None
                        should_retry, version, attempt, wait_s = _handle_task_failure(
                            session,
                            task_run_id,
                            version,
                            attempt,
                            retries,
                            retry_delay_seconds,
                            exc,
                        )
                        if should_retry:
                            if session.is_cancelled():
                                raise FlowCancelledError("cancelled while awaiting retry") from exc
                            await asyncio.sleep(wait_s)
                            continue
                        raise
                    else:
                        _current_task.reset(task_token)
                        if lease_guard is not None:
                            lease_guard.release()
                            lease_guard = None
                        _persist_and_complete(
                            session,
                            task_run_id,
                            task_name,
                            version,
                            value,
                            task_ctx,
                            cache_key,
                            persist_result,
                            active_store,
                        )
                        return value

            wrapper: Any = async_wrapper
        else:

            @functools.wraps(fn)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                flow_ctx = _current_flow.get()
                if flow_ctx is None:
                    raise RustflowError(
                        f"@task `{task_name}` must be invoked inside an active @flow"
                    )
                session = flow_ctx.session
                if session.is_cancelled():
                    raise FlowCancelledError("flow run cancelled before task start")

                active_store = result_store or flow_ctx.result_store or default_result_store()
                pending_meta = _pending_task_meta.get()
                upstream_ids: list[str] = []
                future_handle: Optional[TaskFuture] = None
                if pending_meta is not None:
                    upstream_ids, future_handle = pending_meta
                    _pending_task_meta.set(None)
                task_run_id, version = session.create_task_run(
                    task_key=task_name,
                    name=task_name,
                    cache_key=cache_key,
                    upstream_task_run_ids=upstream_ids,
                )
                if future_handle is not None:
                    future_handle.task_run_id = task_run_id
                attempt = 1

                while True:
                    lease_guard = None
                    while True:
                        should_run, version, extra, marker = _negotiate_running(
                            session,
                            task_run_id,
                            version,
                            attempt,
                            concurrency_tag,
                            concurrency_slots,
                            concurrency_ttl_seconds,
                            concurrency_retry_after_seconds,
                            active_store,
                        )
                        if should_run:
                            lease_guard = extra
                            break
                        if marker == "DELAY":
                            if session.is_cancelled():
                                raise FlowCancelledError("cancelled while awaiting concurrency slot")
                            time.sleep(float(extra))
                            continue
                        return marker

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
                        should_retry, version, attempt, wait_s = _handle_task_failure(
                            session,
                            task_run_id,
                            version,
                            attempt,
                            retries,
                            retry_delay_seconds,
                            exc,
                        )
                        if should_retry:
                            if session.is_cancelled():
                                raise FlowCancelledError("cancelled while awaiting retry") from exc
                            time.sleep(wait_s)
                            continue
                        raise
                    else:
                        _current_task.reset(task_token)
                        if lease_guard is not None:
                            lease_guard.release()
                            lease_guard = None
                        _persist_and_complete(
                            session,
                            task_run_id,
                            task_name,
                            version,
                            value,
                            task_ctx,
                            cache_key,
                            persist_result,
                            active_store,
                        )
                        return value

            wrapper = sync_wrapper

        def submit(*args: Any, **kwargs: Any) -> TaskFuture:
            flow_ctx = _current_flow.get()
            if flow_ctx is None or flow_ctx.executor is None:
                raise RustflowError(
                    f"@task `{task_name}.submit()` must be invoked inside an active @flow"
                )
            wait_for = kwargs.pop("wait_for", None)
            upstream_futs: list[TaskFuture] = []
            _collect_upstream_futures(args, upstream_futs)
            _collect_upstream_futures(kwargs, upstream_futs)
            if wait_for is not None:
                _collect_upstream_futures(wait_for, upstream_futs)

            ctx_copy = contextvars.copy_context()
            fut = TaskFuture(None, task_name)

            def _run_in_thread() -> Any:
                resolved_args = tuple(_resolve_futures(a) for a in args)
                resolved_kwargs = {k: _resolve_futures(v) for k, v in kwargs.items()}
                if wait_for is not None:
                    _resolve_futures(wait_for)
                seen_ids: set[str] = set()
                upstream_ids: list[str] = []
                for uf in upstream_futs:
                    if uf.task_run_id and uf.task_run_id not in seen_ids:
                        seen_ids.add(uf.task_run_id)
                        upstream_ids.append(uf.task_run_id)

                def _invoke() -> Any:
                    meta_tok = _pending_task_meta.set((upstream_ids, fut))
                    try:
                        if inspect.iscoroutinefunction(fn):
                            return asyncio.run(wrapper(*resolved_args, **resolved_kwargs))
                        return wrapper(*resolved_args, **resolved_kwargs)
                    finally:
                        _pending_task_meta.reset(meta_tok)

                return ctx_copy.run(_invoke)

            fut._future = flow_ctx.executor.submit(_run_in_thread)
            return fut

        def map_items(*iterables: Iterable[Any], **static_kwargs: Any) -> list[TaskFuture]:
            futures: list[TaskFuture] = []
            for items in zip(*iterables):
                futures.append(submit(*items, **static_kwargs))
            return futures

        wrapper.submit = submit
        wrapper.map = map_items
        return wrapper  # type: ignore[return-value]

    return decorator
