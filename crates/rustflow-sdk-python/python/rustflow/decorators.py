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
import sys
import threading
import time
import types
import typing
import urllib.error
import urllib.request
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, TypeVar

from . import _native
from .context import (
    CachedResult,
    FlowRunContext,
    TaskFuture,
    TaskRunContext,
    _attach_flow_override,
    _current_flow,
    _current_task,
    _pending_task_meta,
)
from .exceptions import FlowCancelledError, RustflowError, TaskAbortedError
from .results import LocalResultStore, ResultStore, default_result_store
from .runner import attach_logging_bridge, coerce_flow_parameters

F = TypeVar("F", bound=Callable[..., Any])

DEFAULT_API_URL = "http://127.0.0.1:4200"
# Cached values can be arbitrary Python objects, including the string "DELAY".
_CONCURRENCY_DELAY = object()


async def _cleanup(awaitable: typing.Awaitable[Any]) -> Any:
    """Settle one cleanup operation while preserving the caller's original error."""
    operation = asyncio.ensure_future(awaitable)
    while not operation.done():
        try:
            await asyncio.shield(operation)
        except asyncio.CancelledError:
            # Another cancel() must not interrupt the same native operation.
            continue
        except Exception:
            return None
    try:
        return operation.result()
    except (Exception, asyncio.CancelledError):
        return None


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
    if isinstance(value, set):
        return [_resolve_futures(v) for v in value]
    if isinstance(value, dict):
        return {k: _resolve_futures(v) for k, v in value.items()}
    return value


def _try_hydrate_cache(data_ref: str, store: Optional[ResultStore]) -> Any:
    if not data_ref:
        return CachedResult(data_ref="")
    if store is not None and store.supports(data_ref):
        try:
            return store.get(data_ref)
        except RustflowError:
            return CachedResult(data_ref=data_ref)
    return CachedResult(data_ref=data_ref)


def _http_json(
    method: str,
    url: str,
    api_key: Optional[str],
    body: Optional[dict[str, Any]] = None,
    workspace: Optional[str] = None,
) -> tuple[int, Any]:
    headers: dict[str, str] = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    if workspace:
        headers["X-Rustflow-Workspace"] = workspace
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


def _infer_entrypoint(fn: Any) -> tuple[Optional[str], Optional[str]]:
    unwrapped = inspect.unwrap(fn)
    qualname = getattr(unwrapped, "__qualname__", "")
    if not qualname or "<locals>" in qualname:
        return None, None
    try:
        source_file = inspect.getsourcefile(unwrapped)
    except (TypeError, OSError):
        return None, None
    if not source_file:
        return None, None
    path = Path(source_file).resolve()
    return f"{path}:{qualname}", str(path.parent)


def _normalize_schedules(
    *,
    cron: Optional[str],
    interval: Optional[int],
    rrule: Optional[str],
    schedules: Optional[list[dict[str, Any]]],
    timezone_name: str,
) -> tuple[Optional[dict[str, Any]], list[dict[str, Any]]]:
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
    return schedule, schedule_list


def _register_deployment(
    *,
    endpoint: str,
    token: Optional[str],
    namespace: str,
    flow_name: str,
    deployment_name: str,
    param_schema: dict[str, Any],
    cron: Optional[str],
    interval: Optional[int],
    rrule: Optional[str],
    schedules: Optional[list[dict[str, Any]]],
    timezone_name: str,
    parameters: Optional[dict[str, Any]],
    work_pool: Optional[str],
    work_pool_type: Optional[str],
    image: Optional[str],
    work_queue: Optional[str],
    concurrency_limit: Optional[int],
    collision_strategy: str,
    entrypoint: Optional[str],
    working_dir: Optional[str],
    pull_steps: Optional[list[dict[str, Any]]] = None,
    misfire_policy: str = "catch_up_latest",
    catchup_window_secs: Optional[int] = None,
    late_run_expiration_secs: Optional[int] = None,
    paused: bool,
    workspace: Optional[str] = None,
) -> tuple[dict[str, Any], Optional[str], Optional[str]]:
    _, flow_resp = _http_json(
        "POST",
        f"{endpoint}/api/v1/flows",
        token,
        body={"namespace": namespace, "name": flow_name, "labels": {}},
        workspace=workspace,
    )
    flow_id = flow_resp["flow"]["id"]

    work_pool_id: Optional[str] = None
    work_queue_id: Optional[str] = None
    if work_pool:
        existing_pool = None
        offset = 0
        page_limit = 200
        while True:
            _, pools_resp = _http_json(
                "GET",
                f"{endpoint}/api/v1/work-pools?limit={page_limit}&offset={offset}",
                token,
                workspace=workspace,
            )
            page = pools_resp.get("work_pools", [])
            existing_pool = next((p for p in page if p["name"] == work_pool), None)
            if existing_pool is not None or len(page) < page_limit:
                break
            offset += len(page)
        if existing_pool is not None:
            work_pool_id = existing_pool["id"]
        else:
            resolved_type = work_pool_type or ("docker" if image else "process")
            if resolved_type == "process":
                tpl: dict[str, Any] = {
                    "command": [sys.executable, "-m", "rustflow", "execute"],
                    "env": {"PYTHONUNBUFFERED": "1"},
                }
            else:
                tpl = {
                    "command": ["python", "-m", "rustflow", "execute"],
                    "env": {"PYTHONUNBUFFERED": "1"},
                }
                if image:
                    tpl["image"] = image
            _, pool_resp = _http_json(
                "POST",
                f"{endpoint}/api/v1/work-pools",
                token,
                body={
                    "name": work_pool,
                    "pool_type": resolved_type,
                    "base_job_template": tpl,
                    "paused": False,
                },
                workspace=workspace,
            )
            work_pool_id = pool_resp["work_pool"]["id"]

        if work_queue:
            _, queues_resp = _http_json(
                "GET",
                f"{endpoint}/api/v1/work-pools/{work_pool_id}/queues",
                token,
                workspace=workspace,
            )
            existing_queue = next(
                (q for q in queues_resp.get("work_queues", []) if q["name"] == work_queue),
                None,
            )
            if existing_queue is not None:
                work_queue_id = existing_queue["id"]
            else:
                _, q_resp = _http_json(
                    "POST",
                    f"{endpoint}/api/v1/work-pools/{work_pool_id}/queues",
                    token,
                    body={"name": work_queue, "priority": 1, "paused": False},
                    workspace=workspace,
                )
                work_queue_id = q_resp["work_queue"]["id"]

    schedule, schedule_list = _normalize_schedules(
        cron=cron,
        interval=interval,
        rrule=rrule,
        schedules=schedules,
        timezone_name=timezone_name,
    )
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
            "misfire_policy": misfire_policy,
            "catchup_window_secs": catchup_window_secs,
            "late_run_expiration_secs": late_run_expiration_secs,
            "entrypoint": entrypoint,
            "working_dir": working_dir,
            "pull_steps": pull_steps or [],
            "paused": paused,
        },
        workspace=workspace,
    )
    return dep_resp["deployment"], work_pool_id, work_queue_id


def _prepare_session_args(
    fn: Callable[..., Any],
    flow_name: str,
    namespace: str,
    api_url: Optional[str],
    api_key: Optional[str],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    result_store: Optional[ResultStore],
    max_workers: int,
    *,
    workspace: Optional[str] = None,
) -> tuple[dict[str, Any], Optional[FlowRunContext], Optional[ResultStore], int, dict[str, Any]]:
    parent_flow = _current_flow.get()
    parent_task = _current_task.get()
    override = _attach_flow_override.get()

    workspace_ov: Optional[str] = None
    if parent_flow is not None:
        # Nested subflow invocation inside an active @flow / @task
        attach_id = None
        endpoint = api_url or parent_flow.api_url or os.environ.get("RUSTFLOW_API_URL") or DEFAULT_API_URL
        token = api_key if api_key is not None else parent_flow.api_key
        parent_task_run_id = parent_task.task_run_id if parent_task is not None else None
        root_flow_run_id = parent_flow.root_flow_run_id
        parameters_json = json.dumps(kwargs, default=str)
        effective_kwargs = kwargs
    else:
        if override is not None:
            if len(override) >= 5:
                attach_id, endpoint, token_ov, params_ov, workspace_ov = override[:5]
            else:
                attach_id, endpoint, token_ov, params_ov = override
            endpoint = endpoint or api_url or os.environ.get("RUSTFLOW_API_URL") or DEFAULT_API_URL
            token = token_ov if token_ov is not None else (
                api_key if api_key is not None else os.environ.get("RUSTFLOW_API_KEY")
            )
            parameters_json = params_ov if params_ov is not None else (
                os.environ.get("RUSTFLOW_FLOW_RUN_PARAMETERS") or json.dumps(kwargs, default=str)
            )
        else:
            endpoint = api_url or os.environ.get("RUSTFLOW_API_URL") or DEFAULT_API_URL
            token = api_key if api_key is not None else os.environ.get("RUSTFLOW_API_KEY")
            attach_id = (os.environ.get("RUSTFLOW_FLOW_RUN_ID") or "").strip() or None
            parameters_json = os.environ.get("RUSTFLOW_FLOW_RUN_PARAMETERS") or json.dumps(
                kwargs, default=str
            )
        parent_task_run_id = None
        root_flow_run_id = None
        effective_kwargs = kwargs
        if attach_id and not args and not kwargs:
            try:
                parsed = json.loads(parameters_json) if parameters_json else {}
            except json.JSONDecodeError:
                parsed = {}
            if isinstance(parsed, dict):
                effective_kwargs = coerce_flow_parameters(fn, parsed)

    clean_token = token.strip() if token and token.strip() else None
    resolved_ws = (
        workspace
        if workspace is not None
        else (
            workspace_ov
            if workspace_ov is not None
            else (
                (parent_flow.workspace if parent_flow is not None else None)
                or os.environ.get("RUSTFLOW_WORKSPACE")
            )
        )
    )
    clean_ws = resolved_ws.strip() if resolved_ws and resolved_ws.strip() else None
    start_kwargs: dict[str, Any] = {
        "endpoint": endpoint,
        "namespace": namespace,
        "flow_name": flow_name,
        "run_name": f"{flow_name}-run",
        "parameters_json": parameters_json,
        "attach_flow_run_id": attach_id,
        "parent_task_run_id": parent_task_run_id,
        "root_flow_run_id": root_flow_run_id,
        "api_key": clean_token,
        "workspace": clean_ws,
    }
    return start_kwargs, parent_flow, result_store, max(1, max_workers), effective_kwargs


def _bind_started_session(
    session: Any,
    start_kwargs: dict[str, Any],
    parent_flow: Optional[FlowRunContext],
    result_store: Optional[ResultStore],
    pool_workers: int,
) -> tuple[Any, FlowRunContext, Any, Any]:
    resolved_store = (
        result_store
        or (parent_flow.result_store if parent_flow is not None else None)
        or default_result_store()
    )
    executor = ThreadPoolExecutor(max_workers=pool_workers)
    flow_ctx = FlowRunContext(
        session=session,
        flow_run_id=session.flow_run_id,
        root_flow_run_id=start_kwargs["root_flow_run_id"] or session.flow_run_id,
        api_url=start_kwargs["endpoint"],
        api_key=start_kwargs["api_key"],
        workspace=start_kwargs["workspace"],
        result_store=resolved_store,
        executor=executor,
    )
    ctx_token = _current_flow.set(flow_ctx)
    # Clear override while executing the flow body so nested subflows create their own child runs.
    override_token = _attach_flow_override.set(None)
    return session, flow_ctx, ctx_token, override_token


def _start_session(
    fn: Callable[..., Any],
    flow_name: str,
    namespace: str,
    api_url: Optional[str],
    api_key: Optional[str],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    result_store: Optional[ResultStore],
    max_workers: int,
    *,
    workspace: Optional[str] = None,
) -> tuple[Any, FlowRunContext, Any, Any, dict[str, Any]]:
    start_kwargs, parent_flow, rstore, pool_workers, effective_kwargs = _prepare_session_args(
        fn,
        flow_name,
        namespace,
        api_url,
        api_key,
        args,
        kwargs,
        result_store,
        max_workers,
        workspace=workspace,
    )
    try:
        session = _native.NativeFlowSession.start(**start_kwargs)
    except RuntimeError as exc:
        raise RustflowError(str(exc)) from exc
    session, flow_ctx, ctx_token, override_token = _bind_started_session(
        session, start_kwargs, parent_flow, rstore, pool_workers
    )
    return session, flow_ctx, ctx_token, override_token, effective_kwargs


def flow(
    name: Optional[str] = None,
    namespace: str = "default",
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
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
                start_kwargs, parent_flow, rstore, pool_workers, call_kwargs = _prepare_session_args(
                    fn,
                    flow_name,
                    namespace,
                    api_url,
                    api_key,
                    args,
                    kwargs,
                    result_store,
                    max_workers,
                    workspace=workspace,
                )
                startup = asyncio.create_task(
                    asyncio.to_thread(_native.NativeFlowSession.start, **start_kwargs)
                )
                try:
                    raw_session = await asyncio.shield(startup)
                except asyncio.CancelledError as exc:
                    # A native call continues in its thread. If it created a run,
                    # settle that run before propagating cancellation to the caller.
                    raw_session = await _cleanup(startup)
                    if raw_session is not None:
                        await _cleanup(asyncio.to_thread(
                            raw_session.finish, "cancelled", str(exc) or "cancelled during startup"
                        ))
                    raise
                except RuntimeError as exc:
                    raise RustflowError(str(exc)) from exc
                session, flow_ctx, ctx_token, ov_token = _bind_started_session(
                    raw_session, start_kwargs, parent_flow, rstore, pool_workers
                )
                drain = None
                try:
                    with attach_logging_bridge():
                        result = await fn(*args, **call_kwargs)
                        drain = asyncio.create_task(asyncio.to_thread(flow_ctx._shutdown_executor))
                        await asyncio.shield(drain)
                    if session.is_cancelled():
                        raise FlowCancelledError("flow run was cancelled")
                except BaseException as exc:
                    await _cleanup(drain if drain is not None else asyncio.to_thread(flow_ctx._shutdown_executor))
                    cancelled = isinstance(exc, (FlowCancelledError, asyncio.CancelledError))
                    state = "cancelled" if cancelled or session.is_cancelled() else "failed"
                    await _cleanup(asyncio.to_thread(session.finish, state, str(exc) or type(exc).__name__))
                    raise
                else:
                    finish = asyncio.create_task(asyncio.to_thread(session.finish, "completed", None))
                    try:
                        await asyncio.shield(finish)
                    except asyncio.CancelledError:
                        await _cleanup(finish)
                        raise
                    return result
                finally:
                    _attach_flow_override.reset(ov_token)
                    _current_flow.reset(ctx_token)

            wrapper: Any = async_wrapper
        else:

            @functools.wraps(fn)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                session, flow_ctx, ctx_token, ov_token, call_kwargs = _start_session(
                    fn, flow_name, namespace, api_url, api_key, args, kwargs, result_store, max_workers, workspace=workspace
                )
                try:
                    with attach_logging_bridge():
                        result = fn(*args, **call_kwargs)
                except FlowCancelledError as exc:
                    flow_ctx._shutdown_executor()
                    try:
                        session.finish("cancelled", str(exc))
                    except Exception:
                        pass
                    raise
                except BaseException as exc:
                    flow_ctx._shutdown_executor()
                    try:
                        if session.is_cancelled():
                            session.finish("cancelled", str(exc))
                        else:
                            session.finish("failed", str(exc))
                    except Exception:
                        pass
                    raise
                else:
                    flow_ctx._shutdown_executor()
                    if session.is_cancelled():
                        session.finish("cancelled", "cancelled during execution")
                        raise FlowCancelledError("flow run was cancelled")
                    session.finish("completed", None)
                    return result
                finally:
                    _attach_flow_override.reset(ov_token)
                    _current_flow.reset(ctx_token)

            wrapper = sync_wrapper

        def deploy(
            deployment_name: str,
            *,
            work_pool: str,
            work_pool_type: Optional[str] = None,
            image: Optional[str] = None,
            work_queue: Optional[str] = None,
            cron: Optional[str] = None,
            interval: Optional[int] = None,
            rrule: Optional[str] = None,
            schedules: Optional[list[dict[str, Any]]] = None,
            timezone_name: str = "UTC",
            parameters: Optional[dict[str, Any]] = None,
            concurrency_limit: Optional[int] = None,
            collision_strategy: str = "enqueue",
            misfire_policy: str = "catch_up_latest",
            catchup_window_secs: Optional[int] = None,
            late_run_expiration_secs: Optional[int] = None,
            entrypoint: Optional[str] = None,
            working_dir: Optional[str] = None,
            pull_steps: Optional[list[dict[str, Any]]] = None,
            paused: bool = False,
            deploy_api_url: Optional[str] = None,
            deploy_api_key: Optional[str] = None,
            deploy_workspace: Optional[str] = None,
        ) -> dict[str, Any]:
            """Registers this flow as a worker-managed deployment and exits immediately."""
            endpoint = (
                deploy_api_url
                or api_url
                or os.environ.get("RUSTFLOW_API_URL")
                or DEFAULT_API_URL
            ).rstrip("/")
            token = (
                deploy_api_key
                if deploy_api_key is not None
                else (api_key if api_key is not None else os.environ.get("RUSTFLOW_API_KEY"))
            )
            token = token.strip() if token and token.strip() else None
            ws = (
                deploy_workspace
                if deploy_workspace is not None
                else (workspace if workspace is not None else os.environ.get("RUSTFLOW_WORKSPACE"))
            )
            ws = ws.strip() if ws and ws.strip() else None

            inferred_ep, inferred_wd = _infer_entrypoint(fn)
            resolved_ep = entrypoint or inferred_ep
            # When pull_steps are supplied, do not pin the deploying machine's local working_dir.
            resolved_wd = working_dir if working_dir is not None else (None if pull_steps else inferred_wd)
            if not resolved_ep:
                raise RustflowError(
                    "cannot infer entrypoint for local/closure flow; pass entrypoint='path/to/file.py:flow_fn'"
                )

            dep, _pool_id, _queue_id = _register_deployment(
                endpoint=endpoint,
                token=token,
                namespace=namespace,
                flow_name=flow_name,
                deployment_name=deployment_name,
                param_schema=param_schema,
                cron=cron,
                interval=interval,
                rrule=rrule,
                schedules=schedules,
                timezone_name=timezone_name,
                parameters=parameters,
                work_pool=work_pool,
                work_pool_type=work_pool_type,
                image=image,
                work_queue=work_queue,
                concurrency_limit=concurrency_limit,
                collision_strategy=collision_strategy,
                misfire_policy=misfire_policy,
                catchup_window_secs=catchup_window_secs,
                late_run_expiration_secs=late_run_expiration_secs,
                entrypoint=resolved_ep,
                working_dir=resolved_wd,
                pull_steps=pull_steps,
                paused=paused,
                workspace=ws,
            )
            return dep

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
            misfire_policy: str = "catch_up_latest",
            catchup_window_secs: Optional[int] = None,
            late_run_expiration_secs: Optional[int] = None,
            poll_interval: float = 0.5,
            max_concurrent: int = 4,
            worker_name: Optional[str] = None,
            entrypoint: Optional[str] = None,
            working_dir: Optional[str] = None,
            pull_steps: Optional[list[dict[str, Any]]] = None,
            serve_api_url: Optional[str] = None,
            serve_api_key: Optional[str] = None,
            serve_workspace: Optional[str] = None,
            stop_event: Optional[threading.Event] = None,
            max_runs: Optional[int] = None,
        ) -> int:
            """Registers this flow (no bootstrap run) and atomically claims/executes runs via WorkerService."""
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
            ws = (
                serve_workspace
                if serve_workspace is not None
                else (workspace if workspace is not None else os.environ.get("RUSTFLOW_WORKSPACE"))
            )
            ws = ws.strip() if ws and ws.strip() else None

            pool_name = work_pool or f"serve-{namespace}-{flow_name}-{deployment_name}"
            inferred_ep, inferred_wd = _infer_entrypoint(fn)
            resolved_ep = entrypoint or inferred_ep
            resolved_wd = working_dir or inferred_wd

            dep, _pool_id, _queue_id = _register_deployment(
                endpoint=endpoint,
                token=token,
                namespace=namespace,
                flow_name=flow_name,
                deployment_name=deployment_name,
                param_schema=param_schema,
                cron=cron,
                interval=interval,
                rrule=rrule,
                schedules=schedules,
                timezone_name=timezone_name,
                parameters=parameters,
                work_pool=pool_name,
                work_pool_type="process",
                image=None,
                work_queue=work_queue,
                concurrency_limit=concurrency_limit,
                collision_strategy=collision_strategy,
                misfire_policy=misfire_policy,
                catchup_window_secs=catchup_window_secs,
                late_run_expiration_secs=late_run_expiration_secs,
                entrypoint=resolved_ep,
                working_dir=resolved_wd,
                pull_steps=pull_steps,
                paused=False,
                workspace=ws,
            )
            dep_id = dep["id"]

            resolved_worker_name = worker_name or f"serve-{os.getpid()}-{threading.get_ident()}"
            worker = _native.NativeWorkerClient.connect_and_register(
                endpoint=endpoint,
                work_pool_name=pool_name,
                worker_name=resolved_worker_name,
                metadata_json=json.dumps({"mode": "serve", "max_concurrent": max_concurrent}),
                api_key=token,
                workspace=ws,
            )
            hb_interval = max(0.5, worker.heartbeat_interval_ms / 1000.0)
            concurrency = max(1, max_concurrent)
            submitted = 0
            in_flight: list[Future[None]] = []
            state_lock = threading.Lock()
            hb_stop = threading.Event()
            superseded_event = threading.Event()
            hb_status = {"mode": "online"}

            def _is_superseded_error(exc: BaseException) -> bool:
                msg = str(exc).lower()
                return "worker session superseded" in msg or "aborted" in msg

            def _hb_loop() -> None:
                while not hb_stop.is_set():
                    with state_lock:
                        status_val = hb_status["mode"]
                        active_count = sum(1 for f in in_flight if not f.done())
                    try:
                        worker.heartbeat(status_val, active_count)
                    except Exception as exc:
                        if _is_superseded_error(exc):
                            print("rustflow serve: worker session superseded during heartbeat; exiting", file=sys.stderr)
                            superseded_event.set()
                            break
                    hb_stop.wait(timeout=hb_interval)

            hb_thread = threading.Thread(target=_hb_loop, name="rustflow-serve-hb", daemon=True)
            hb_thread.start()

            def _run_assignment(item: dict[str, Any]) -> None:
                run_id = item["flow_run_id"]
                item_dep_id = item.get("deployment_id")
                if item_dep_id and item_dep_id != dep_id:
                    try:
                        worker.report_infra_event(
                            run_id,
                            "process_failed",
                            f"deployment mismatch on shared pool: serve handles {dep_id}, got {item_dep_id}",
                        )
                    except Exception:
                        pass
                    return
                params_json = item.get("parameters_json") or "{}"
                try:
                    raw_params = json.loads(params_json)
                except json.JSONDecodeError:
                    raw_params = {}
                call_kwargs = coerce_flow_parameters(fn, raw_params)
                ov_tok = _attach_flow_override.set((run_id, endpoint, token, params_json, ws))
                try:
                    if inspect.iscoroutinefunction(fn):
                        asyncio.run(wrapper(**call_kwargs))
                    else:
                        wrapper(**call_kwargs)
                except FlowCancelledError as exc:
                    try:
                        worker.report_infra_event(run_id, "process_cancelled", str(exc) or "cancelled")
                    except Exception:
                        pass
                except BaseException as exc:
                    try:
                        worker.report_infra_event(run_id, "process_failed", str(exc))
                    except Exception:
                        pass
                else:
                    try:
                        worker.report_infra_event(run_id, "process_exited", "serve completed")
                    except Exception:
                        pass
                finally:
                    _attach_flow_override.reset(ov_tok)

            try:
                with ThreadPoolExecutor(max_workers=concurrency) as pool:
                    try:
                        while True:
                            with state_lock:
                                in_flight[:] = [f for f in in_flight if not f.done()]
                                active_now = len(in_flight)
                            if superseded_event.is_set():
                                break
                            if stop_event is not None and stop_event.is_set():
                                break
                            if max_runs is not None and submitted >= max_runs:
                                break

                            available = concurrency - active_now
                            if max_runs is not None:
                                available = min(available, max_runs - submitted)

                            if available > 0:
                                try:
                                    raw_assignments = worker.poll_work(limit=available)
                                except Exception as exc:
                                    if _is_superseded_error(exc):
                                        print("rustflow serve: worker session superseded on poll_work; exiting", file=sys.stderr)
                                        superseded_event.set()
                                        break
                                    print(f"rustflow serve: poll_work failed ({exc}); retrying", file=sys.stderr)
                                    if stop_event is not None:
                                        stop_event.wait(timeout=poll_interval)
                                    else:
                                        time.sleep(poll_interval)
                                    continue
                                with state_lock:
                                    for raw in raw_assignments:
                                        item = json.loads(raw)
                                        in_flight.append(pool.submit(_run_assignment, item))
                                        submitted += 1
                                        if max_runs is not None and submitted >= max_runs:
                                            break
                                if raw_assignments:
                                    continue

                            if stop_event is not None:
                                stop_event.wait(timeout=poll_interval)
                            else:
                                time.sleep(poll_interval)
                    except KeyboardInterrupt:
                        pass
                    with state_lock:
                        hb_status["mode"] = "draining"
                        drain_futs = list(in_flight)
                    for fut in drain_futs:
                        try:
                            fut.result()
                        except Exception:
                            pass
            finally:
                hb_stop.set()
                hb_thread.join(timeout=2.0)
                if not superseded_event.is_set():
                    try:
                        worker.heartbeat("offline", 0)
                    except Exception:
                        pass
            return submitted

        wrapper.parameter_schema = param_schema
        wrapper.deploy = deploy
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
        return False, version, wait_s, _CONCURRENCY_DELAY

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
                task_run_id, version = await asyncio.to_thread(
                    session.create_task_run,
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
                        should_run, version, extra, marker = await asyncio.to_thread(
                            _negotiate_running,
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
                        if marker is _CONCURRENCY_DELAY:
                            if session.is_cancelled():
                                try:
                                    await asyncio.shield(
                                        asyncio.to_thread(
                                            session.propose_task_state,
                                            task_run_id,
                                            version,
                                            "cancelled",
                                            "cancelled while awaiting concurrency slot",
                                            None,
                                            "{}",
                                        )
                                    )
                                except BaseException:
                                    pass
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
                    except (FlowCancelledError, asyncio.CancelledError, KeyboardInterrupt, SystemExit) as exc:
                        _current_task.reset(task_token)
                        if lease_guard is not None:
                            rel_fut = asyncio.to_thread(lease_guard.release)
                            try:
                                await asyncio.shield(rel_fut)
                            except asyncio.CancelledError:
                                try:
                                    await rel_fut
                                except Exception:
                                    pass
                            except Exception:
                                pass
                            lease_guard = None
                        cancel_fut = asyncio.to_thread(
                            session.propose_task_state,
                            task_run_id,
                            version,
                            "cancelled",
                            str(exc) or type(exc).__name__,
                            None,
                            "{}",
                        )
                        try:
                            await asyncio.shield(cancel_fut)
                        except asyncio.CancelledError:
                            try:
                                await cancel_fut
                            except Exception:
                                pass
                        except Exception:
                            pass
                        raise
                    except Exception as exc:
                        _current_task.reset(task_token)
                        if lease_guard is not None:
                            try:
                                await asyncio.shield(asyncio.to_thread(lease_guard.release))
                            except BaseException:
                                pass
                            lease_guard = None
                        should_retry, version, attempt, wait_s = await asyncio.to_thread(
                            _handle_task_failure,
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
                                try:
                                    await asyncio.shield(
                                        asyncio.to_thread(
                                            session.propose_task_state,
                                            task_run_id,
                                            version,
                                            "cancelled",
                                            "cancelled while awaiting retry",
                                            None,
                                            "{}",
                                        )
                                    )
                                except BaseException:
                                    pass
                                raise FlowCancelledError("cancelled while awaiting retry") from exc
                            await asyncio.sleep(wait_s)
                            continue
                        raise
                    else:
                        _current_task.reset(task_token)
                        if lease_guard is not None:
                            try:
                                await asyncio.shield(asyncio.to_thread(lease_guard.release))
                            except BaseException:
                                pass
                            lease_guard = None
                        try:
                            await asyncio.to_thread(
                                _persist_and_complete,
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
                        except Exception as persist_exc:
                            try:
                                await asyncio.shield(
                                    asyncio.to_thread(
                                        session.propose_task_state,
                                        task_run_id,
                                        version,
                                        "failed",
                                        str(persist_exc) or type(persist_exc).__name__,
                                        None,
                                        "{}",
                                    )
                                )
                            except BaseException:
                                pass
                            raise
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
                        if marker is _CONCURRENCY_DELAY:
                            if session.is_cancelled():
                                try:
                                    session.propose_task_state(
                                        task_run_id,
                                        version,
                                        "cancelled",
                                        "cancelled while awaiting concurrency slot",
                                        None,
                                        "{}",
                                    )
                                except Exception:
                                    pass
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
                    except (FlowCancelledError, asyncio.CancelledError, KeyboardInterrupt, SystemExit) as exc:
                        _current_task.reset(task_token)
                        if lease_guard is not None:
                            try:
                                lease_guard.release()
                            except Exception:
                                pass
                            lease_guard = None
                        try:
                            session.propose_task_state(
                                task_run_id, version, "cancelled", str(exc) or type(exc).__name__, None, "{}"
                            )
                        except Exception:
                            pass
                        raise
                    except Exception as exc:
                        _current_task.reset(task_token)
                        if lease_guard is not None:
                            try:
                                lease_guard.release()
                            except Exception:
                                pass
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
                                try:
                                    session.propose_task_state(
                                        task_run_id,
                                        version,
                                        "cancelled",
                                        "cancelled while awaiting retry",
                                        None,
                                        "{}",
                                    )
                                except Exception:
                                    pass
                                raise FlowCancelledError("cancelled while awaiting retry") from exc
                            time.sleep(wait_s)
                            continue
                        raise
                    else:
                        _current_task.reset(task_token)
                        if lease_guard is not None:
                            try:
                                lease_guard.release()
                            except Exception:
                                pass
                            lease_guard = None
                        try:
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
                        except Exception as persist_exc:
                            try:
                                session.propose_task_state(
                                    task_run_id,
                                    version,
                                    "failed",
                                    str(persist_exc) or type(persist_exc).__name__,
                                    None,
                                    "{}",
                                )
                            except Exception:
                                pass
                            raise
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

            pending_underlying = []
            seen_underlying: set[int] = set()
            for uf in upstream_futs:
                raw_f = uf._future
                if raw_f is not None and id(raw_f) not in seen_underlying:
                    seen_underlying.add(id(raw_f))
                    pending_underlying.append(raw_f)

            if not pending_underlying:
                fut._future = flow_ctx.executor.submit(_run_in_thread)
                flow_ctx._track_submission(fut._future)
                return fut

            outer: Future[Any] = Future()
            fut._future = outer
            flow_ctx._track_submission(outer)
            gate_lock = threading.Lock()
            remaining = len(pending_underlying)
            dispatched = False

            def _run_into_outer(cancelled: bool, failure: Optional[BaseException]) -> None:
                if cancelled:
                    outer.cancel()
                    return
                if not outer.set_running_or_notify_cancel():
                    return
                if failure is not None:
                    outer.set_exception(failure)
                    return
                try:
                    result = _run_in_thread()
                except BaseException as exc:
                    outer.set_exception(exc)
                else:
                    outer.set_result(result)

            def _on_upstream_done(done_fut: Future[Any]) -> None:
                nonlocal remaining, dispatched
                with gate_lock:
                    if dispatched:
                        return
                    cancelled = done_fut.cancelled()
                    failure = None if cancelled else done_fut.exception()
                    remaining -= 1
                    if remaining and not cancelled and failure is None:
                        return
                    dispatched = True
                # Future callbacks run inline. Completing failures here would
                # recurse through the entire DAG and strand deep descendants.
                try:
                    flow_ctx.executor.submit(_run_into_outer, cancelled, failure)
                except BaseException as exc:
                    outer.set_exception(exc)

            for raw_f in pending_underlying:
                raw_f.add_done_callback(_on_upstream_done)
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
