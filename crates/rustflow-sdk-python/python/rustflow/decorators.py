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
import urllib.parse
import urllib.request
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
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
from .waits import _SuspendFlow
from .pull import _validate_deployment_step
from .results import LocalResultStore, ResultStore, default_result_store
from .runner import (
    FlowCall, attach_logging_bridge, coerce_flow_parameters, parameter_json_default,
    parse_parameters_json,
)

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


def _scope_local_refs(node: Any, reference: str) -> Any:
    """Rebase local pointers without mutating the model's cached schema."""
    if isinstance(node, list):
        return [_scope_local_refs(child, reference) for child in node]
    if not isinstance(node, dict):
        return node
    result = {key: _scope_local_refs(value, reference) for key, value in node.items()}
    ref = node.get("$ref")
    if isinstance(ref, str) and (ref == "#" or ref.startswith("#/")):
        result["$ref"] = reference + ref[1:]
    return result


def _model_schema(ann: Any, defs: Optional[dict[str, Any]]) -> dict[str, Any]:
    """Give each model its own local definitions, including recursive ones."""
    name = getattr(ann, "__name__", None)
    if defs is None or not name:
        return ann.model_json_schema()
    key = name
    index = 1
    while True:
        escaped = key.replace("~", "~0").replace("/", "~1")
        reference = f"#/$defs/{escaped}"
        # Keep nested $defs in the model itself. Hoisting them would let
        # another model overwrite them, or a recursive root overwrite itself.
        try:
            schema = ann.model_json_schema(ref_template=reference + "/$defs/{model}")
        except TypeError:
            # Some model-like classes expose only a no-argument schema method.
            schema = _scope_local_refs(ann.model_json_schema(), reference)
        if not isinstance(schema, dict):
            return {"type": "object"}
        if key not in defs or defs[key] == schema:
            defs[key] = schema
            return {"$ref": reference}
        index += 1
        key = f"{name}_{index}"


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
        args = typing.get_args(ann)
        if len(args) == 2:
            values = _annotation_to_schema(args[1], defs)
            if values:
                return {"type": "object", "additionalProperties": values}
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
            return _model_schema(ann, defs)
        except Exception:
            return {"type": "object"}
    if origin is typing.Union or isinstance(ann, types.UnionType):
        variants = [_annotation_to_schema(a, defs) for a in typing.get_args(ann)]
        # An empty schema is an unconstrained alternative. Dropping it would
        # turn Any | None (or an unsupported type | None) into a null-only field.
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
        if param.kind == inspect.Parameter.VAR_KEYWORD:
            continue
        ann = hints.get(param_name, param.annotation)
        if param.kind == inspect.Parameter.VAR_POSITIONAL:
            values: dict[str, Any] = {"type": "array"}
            item = _annotation_to_schema(ann, defs)
            if item:
                values["items"] = item
            properties[param_name] = values
            continue
        prop: dict[str, Any] = (
            _annotation_to_schema(ann, defs)
            if ann is not inspect.Parameter.empty
            else {}
        )
        # Nullable annotations allow an explicit None. Only a default lets
        # callers omit the argument when the worker invokes the function.
        if param.default is inspect.Parameter.empty:
            required.append(param_name)
        else:
            if isinstance(param.default, enum.Enum):
                prop["default"] = param.default.value
            elif isinstance(param.default, (str, int, float, bool, list, dict)) or param.default is None:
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
        data = json.dumps(body, default=parameter_json_default).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        raise RustflowError(f"HTTP {method} {url} failed ({exc.code}): {raw}") from exc


def _check_pull_limit_support(
    endpoint: str, steps: list[dict[str, Any]]
) -> dict[int, dict[str, Any]]:
    """Legacy servers silently drop limits. Check before the first write."""
    requested: dict[int, dict[str, Any]] = {}
    for index, step in enumerate(steps):
        limits = {k: step[k] for k in ("max_bytes", "max_files") if step.get(k) is not None}
        if limits:
            requested[index] = {"kind": step["kind"], **limits}
    if not requested:
        return {}

    # This public endpoint describes supported fields even for backported servers.
    try:
        _, spec = _http_json("GET", f"{endpoint}/openapi.json", None)
        variants = spec["components"]["schemas"]["PullStep"]["oneOf"]
        fields = {
            variant["properties"]["kind"]["const"]: variant["properties"]
            for variant in variants
        }
    except (KeyError, TypeError, json.JSONDecodeError, OSError, RustflowError) as exc:
        raise RustflowError("Cannot verify server support for pull limits via /openapi.json") from exc
    for step in requested.values():
        if not step.keys() <= fields.get(step["kind"], {}).keys():
            raise RustflowError("Upgrade the server before registering a deployment with pull limits")
    return requested


def _infer_entrypoint(
    fn: Any, pull_steps: Optional[list[dict[str, Any]]] = None
) -> tuple[Optional[str], Optional[str]]:
    if pull_steps is not None:
        _validate_specs("pull_steps", pull_steps)
        for index, step in enumerate(pull_steps):
            _validate_deployment_step(step, index)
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
    if pull_steps:
        # The pulled checkout on another host cannot use the deployer's
        # absolute path. Infer from the project directory, accounting for
        # any final set_working_directory steps inside that checkout.
        root = Path.cwd().resolve()
        base = root
        for step in pull_steps:
            if step.get("kind") == "set_working_directory":
                base = (base / str(step.get("directory") or ".")).resolve()
            else:
                base = root
        relative = path.relative_to(base) if path.is_relative_to(base) else Path(path.name)
        return f"{relative.as_posix()}:{qualname}", None
    return f"{path}:{qualname}", str(path.parent)


def _validate_specs(field: str, specs: Any) -> None:
    if not isinstance(specs, list):
        raise RustflowError(f"{field} must be a list")
    for i, spec in enumerate(specs):
        kind = spec.get("kind") if isinstance(spec, dict) else None
        if not isinstance(kind, str) or not kind.strip():
            raise RustflowError(f"{field}[{i}] must be an object with a kind")


def _normalize_schedules(
    *,
    cron: Optional[str],
    interval: Optional[int],
    rrule: Optional[str],
    schedules: Optional[list[dict[str, Any]]],
    timezone_name: str,
) -> tuple[Optional[dict[str, Any]], list[dict[str, Any]]]:
    if schedules is not None:
        _validate_specs("schedules", schedules)
    schedule_list: list[dict[str, Any]] = list(schedules) if schedules else []
    schedule: Optional[dict[str, Any]] = None
    if not schedule_list:
        if cron is not None:
            schedule = {"kind": "cron", "expression": cron, "timezone": timezone_name}
        elif interval is not None:
            if isinstance(interval, str) and interval.strip().isdecimal():
                interval = int(interval)
            elif isinstance(interval, float) and interval.is_integer():
                interval = int(interval)
            schedule = {"kind": "interval", "seconds": interval, "anchor_time": None}
        elif rrule is not None:
            schedule = {"kind": "rrule", "rrule": rrule, "timezone": timezone_name}
        if schedule is not None:
            schedule_list = [schedule]
    else:
        schedule = schedule_list[0]
    for index, spec in enumerate(schedule_list):
        if spec["kind"] == "interval":
            seconds = spec.get("seconds")
            # Rust computes interval offsets as signed microseconds.
            if type(seconds) is not int or not 1 <= seconds <= (2**63 - 1) // 1_000_000:
                raise RustflowError("interval must be a positive whole number of seconds in range")
        elif spec["kind"] in ("cron", "rrule", "r_rule"):
            field = "expression" if spec["kind"] == "cron" else "rrule"
            for key in (field, "timezone"):
                value = spec.get(key)
                if not isinstance(value, str) or not value.strip():
                    raise RustflowError(f"schedules[{index}] {spec['kind']} requires a non-empty {key}")
        else:
            raise RustflowError(f"schedules[{index}] has an unknown kind: {spec['kind']!r}")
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
    # Reject malformed options before the first write, including empty values
    # that would otherwise be silently replaced with defaults.
    if parameters is not None and not isinstance(parameters, dict):
        raise RustflowError("parameters must be a JSON object")
    if not isinstance(deployment_name, str) or not deployment_name.strip():
        raise RustflowError("deployment_name must be a non-empty name")
    if work_pool is not None and (not isinstance(work_pool, str) or not work_pool.strip()):
        raise RustflowError("work_pool must be a non-empty name")
    if collision_strategy not in ("enqueue", "cancel_new", "cancel_old"):
        raise RustflowError("collision_strategy must be enqueue, cancel_new or cancel_old")
    if misfire_policy not in ("skip", "catch_up_latest", "catch_up_all"):
        raise RustflowError("misfire_policy must be skip, catch_up_latest or catch_up_all")
    if work_queue is not None:
        if not isinstance(work_queue, str) or not work_queue.strip():
            raise RustflowError("work_queue must be a non-empty name")
        # Storage trims queue names on insert. Match that key during lookup
        # so a padded name cannot reset a paused queue to the SDK defaults.
        work_queue = work_queue.strip()
        if not work_pool:
            raise RustflowError("work_queue requires a work_pool")
    if concurrency_limit is not None and (
        type(concurrency_limit) is not int or not 1 <= concurrency_limit <= 2**63 - 1
    ):
        raise RustflowError("concurrency_limit must be a positive integer in range")
    for field, seconds in (
        ("catchup_window_secs", catchup_window_secs),
        ("late_run_expiration_secs", late_run_expiration_secs),
    ):
        if seconds is not None and (type(seconds) is not int or not 0 <= seconds <= 365 * 86400 * 10):
            raise RustflowError(f"{field} must be a whole number of seconds between 0 and 315360000")
    schedule, schedule_list = _normalize_schedules(
        cron=cron,
        interval=interval,
        rrule=rrule,
        schedules=schedules,
        timezone_name=timezone_name,
    )
    requested_limits = _check_pull_limit_support(endpoint, pull_steps or [])
    _, flow_resp = _http_json(
        "POST",
        f"{endpoint}/api/v1/flows",
        token,
        body={"namespace": namespace, "name": flow_name},
        workspace=workspace,
    )
    flow_id = flow_resp["flow"]["id"]

    work_pool_id: Optional[str] = None
    work_queue_id: Optional[str] = None
    if work_pool:
        existing_pool = None
        offset = 0
        page_limit = 200
        # New servers resolve a unique name with an indexed lookup. Keep
        # paging and checking the result for older servers ignoring the filter.
        pool_filter = urllib.parse.urlencode({"name": work_pool})
        while True:
            _, pools_resp = _http_json(
                "GET",
                f"{endpoint}/api/v1/work-pools?limit={page_limit}&offset={offset}&{pool_filter}",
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
                    "if_not_exists": True,
                },
                workspace=workspace,
            )
            work_pool_id = pool_resp["work_pool"]["id"]

        if work_queue:
            queue_filter = urllib.parse.urlencode({"name": work_queue})
            _, queues_resp = _http_json(
                "GET",
                f"{endpoint}/api/v1/work-pools/{work_pool_id}/queues?{queue_filter}",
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
                    body={"name": work_queue, "priority": 1, "paused": False, "if_not_exists": True},
                    workspace=workspace,
                )
                work_queue_id = q_resp["work_queue"]["id"]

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
    deployment = dep_resp["deployment"]
    saved = deployment.get("pull_steps") or []
    for i, required in requested_limits.items():
        if (
            not isinstance(saved, list) or i >= len(saved)
            or not isinstance(saved[i], dict) or not required.items() <= saved[i].items()
        ):
            raise RustflowError(
                "Deployment was saved without the requested pull limits. "
                "Review the deployment and upgrade all servers before running it."
            )
    return deployment, work_pool_id, work_queue_id


def _flow_parameters_json(
    fn: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]
) -> str:
    """Record only supplied arguments, preserving the existing flat keyword format."""
    if not args:
        return json.dumps(kwargs, default=parameter_json_default)
    signature = inspect.signature(fn)
    supplied = signature.bind(*args, **kwargs).arguments
    for param in signature.parameters.values():
        if param.kind == inspect.Parameter.VAR_KEYWORD and param.name in supplied:
            extras = supplied.pop(param.name)
            if supplied.keys() & extras.keys():
                # Python permits a positional-only name inside **kwargs.
                supplied[param.name] = extras
            else:
                supplied.update(extras)
    return json.dumps(supplied, default=parameter_json_default)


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
) -> tuple[dict[str, Any], Optional[FlowRunContext], Optional[ResultStore], int, FlowCall]:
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
        parameters_json = _flow_parameters_json(fn, args, kwargs)
        call = FlowCall(args, kwargs)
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
                os.environ.get("RUSTFLOW_FLOW_RUN_PARAMETERS") or _flow_parameters_json(fn, args, kwargs)
            )
        else:
            endpoint = api_url or os.environ.get("RUSTFLOW_API_URL") or DEFAULT_API_URL
            token = api_key if api_key is not None else os.environ.get("RUSTFLOW_API_KEY")
            attach_id = (os.environ.get("RUSTFLOW_FLOW_RUN_ID") or "").strip() or None
            parameters_json = os.environ.get("RUSTFLOW_FLOW_RUN_PARAMETERS") or _flow_parameters_json(
                fn, args, kwargs
            )
        parent_task_run_id = None
        root_flow_run_id = None
        call = FlowCall(args, kwargs)
        if attach_id and not args and not kwargs:
            call = coerce_flow_parameters(fn, parse_parameters_json(parameters_json))

    clean_token = token.strip() if token and token.strip() else None
    # A worker must attach in the workspace where it claimed the run, even
    # when the deployed Python function has a local workspace default.
    resolved_ws = workspace_ov if workspace_ov is not None else workspace
    if resolved_ws is None:
        resolved_ws = (parent_flow.workspace if parent_flow is not None else None)
        resolved_ws = resolved_ws or os.environ.get("RUSTFLOW_WORKSPACE")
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
    return start_kwargs, parent_flow, result_store, max(1, max_workers), call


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
    if parent_flow is None and start_kwargs["attach_flow_run_id"]:
        params = json.loads(start_kwargs["parameters_json"] or "{}")
        if isinstance(params, dict):
            flow_ctx.attached_execution = params.get("execution_id")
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
) -> tuple[Any, FlowRunContext, Any, Any, FlowCall]:
    start_kwargs, parent_flow, rstore, pool_workers, call = _prepare_session_args(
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
    return session, flow_ctx, ctx_token, override_token, call


def flow(
    name: str | F | None = None,
    namespace: str = "default",
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
    result_store: Optional[ResultStore] = None,
    max_workers: int = 8,
) -> Callable[[F], F] | F:
    """Mark a sync or async function as a flow using @flow or @flow(...)."""

    def decorator(fn: F) -> F:
        flow_name = name if isinstance(name, str) and name else fn.__name__
        param_schema = build_parameter_schema(fn)

        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                start_kwargs, parent_flow, rstore, pool_workers, call = _prepare_session_args(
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
                # The caller task identifies the parent edge only. Child code
                # and logging must run in the new flow's own context.
                parent_token = _current_task.set(None)
                try:
                    with attach_logging_bridge():
                        drain = None
                        try:
                            result = await fn(*call.args, **call.kwargs)
                            drain = asyncio.create_task(asyncio.to_thread(flow_ctx._shutdown_executor))
                            await asyncio.shield(drain)
                        except BaseException:
                            await _cleanup(drain if drain is not None else asyncio.to_thread(flow_ctx._shutdown_executor))
                            raise
                    if session.is_cancelled():
                        raise FlowCancelledError("flow run was cancelled")
                except _SuspendFlow as wait:
                    await _native_step(session.finish, "paused", wait.key)
                    return None
                except BaseException as exc:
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
                    _current_task.reset(parent_token)
                    _attach_flow_override.reset(ov_token)
                    _current_flow.reset(ctx_token)

            wrapper: Any = async_wrapper
        else:

            @functools.wraps(fn)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                session, flow_ctx, ctx_token, ov_token, call = _start_session(
                    fn, flow_name, namespace, api_url, api_key, args, kwargs, result_store, max_workers, workspace=workspace
                )
                parent_token = _current_task.set(None)
                try:
                    with attach_logging_bridge():
                        try:
                            result = fn(*call.args, **call.kwargs)
                        finally:
                            flow_ctx._shutdown_executor()
                except _SuspendFlow as wait:
                    session.finish("paused", wait.key)
                    return None
                except FlowCancelledError as exc:
                    try:
                        session.finish("cancelled", str(exc))
                    except Exception:
                        pass
                    raise
                except BaseException as exc:
                    try:
                        if session.is_cancelled():
                            session.finish("cancelled", str(exc))
                        else:
                            session.finish("failed", str(exc))
                    except Exception:
                        pass
                    raise
                else:
                    if session.is_cancelled():
                        session.finish("cancelled", "cancelled during execution")
                        raise FlowCancelledError("flow run was cancelled")
                    session.finish("completed", None)
                    return result
                finally:
                    _current_task.reset(parent_token)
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

            inferred_ep, inferred_wd = _infer_entrypoint(fn, pull_steps)
            resolved_ep = entrypoint or inferred_ep
            resolved_wd = working_dir if working_dir is not None else inferred_wd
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
            # Reject invalid settings before registering a deployment or starting its
            # heartbeat. A failed u32 conversion must not turn into a poll retry loop.
            if type(max_concurrent) is not int or not 1 <= max_concurrent <= 2**32 - 1:
                raise RustflowError("max_concurrent must be a positive 32-bit unsigned integer")
            if max_runs is not None and (type(max_runs) is not int or max_runs < 0):
                raise RustflowError("max_runs must be a non-negative integer")
            if type(poll_interval) not in (int, float) or not 0 < poll_interval <= threading.TIMEOUT_MAX:
                raise RustflowError("poll_interval must be a positive finite timeout in seconds")
            if worker_name is not None and (not isinstance(worker_name, str) or not worker_name.strip()):
                raise RustflowError("worker_name must be a non-empty name")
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

            pool_name = work_pool if work_pool is not None else f"serve-{namespace}-{flow_name}-{deployment_name}"
            inferred_ep, inferred_wd = _infer_entrypoint(fn, pull_steps)
            resolved_ep = entrypoint or inferred_ep
            resolved_wd = working_dir if working_dir is not None else inferred_wd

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
            concurrency = max_concurrent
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
                if item_dep_id != dep_id:
                    try:
                        worker.report_infra_event(
                            run_id,
                            "process_failed",
                            f"deployment mismatch on shared pool: serve handles {dep_id}, got {item_dep_id}",
                        )
                    except Exception:
                        pass
                    return
                ov_tok = None
                try:
                    params_json = item["parameters_json"]
                    raw_params = parse_parameters_json(params_json)
                    call = coerce_flow_parameters(fn, raw_params)
                    ov_tok = _attach_flow_override.set((run_id, endpoint, token, params_json, ws))
                    if inspect.iscoroutinefunction(fn):
                        asyncio.run(wrapper(*call.args, **call.kwargs))
                    else:
                        wrapper(*call.args, **call.kwargs)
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
                    if ov_tok is not None:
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
                                    raw_assignments = worker.poll_work(
                                        limit=available, deployment_id=dep_id, max_concurrent=concurrency,
                                    )
                                except NotImplementedError as exc:
                                    # An older server cannot safely serve a single deployment.
                                    raise RustflowError(str(exc)) from exc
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
        wrapper._rustflow_flow = (namespace, flow_name)
        wrapper.deploy = deploy
        wrapper.serve = serve
        return wrapper  # type: ignore[return-value]

    return decorator(name) if callable(name) else decorator


def _wait_intervals(session: Any, seconds: float, reason: str) -> typing.Iterator[float]:
    # is_cancelled reads the native token updated by the gRPC signal stream.
    # Use a monotonic deadline and keep both sync and async delays interruptible.
    deadline = time.monotonic() + seconds
    while True:
        if session.is_cancelled():
            raise FlowCancelledError(reason)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        yield min(remaining, 0.1)


def _cancel_task(session: Any, task_run_id: str, version: int, message: str) -> None:
    try:
        session.propose_task_state(task_run_id, version, "cancelled", message, None, "{}")
    except Exception:
        pass  # Preserve the original cancellation.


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


_TASK_CANCELLED = (FlowCancelledError, asyncio.CancelledError, KeyboardInterrupt, SystemExit)


async def _native_step(fn: Callable[..., Any], *args: Any) -> Any:
    """Wait for a state-changing thread to settle before cancelling its task."""
    operation = asyncio.create_task(asyncio.to_thread(fn, *args))
    try:
        return await asyncio.shield(operation)
    except asyncio.CancelledError:
        await _cleanup(operation)
        raise


class _TaskExecution:
    """One task's server version and lease, shared by sync and async execution.

    Each blocking operation records its result before returning to the event loop.
    A cancellation racing the RPC can then release the right lease and use the
    version the server actually accepted.
    """

    def __init__(self, name: str, cache_key: Optional[str], store: Optional[ResultStore]):
        flow_ctx = _current_flow.get()
        if flow_ctx is None:
            raise RustflowError(f"@task `{name}` must be invoked inside an active @flow")
        self.session = flow_ctx.session
        if self.session.is_cancelled():
            raise FlowCancelledError("flow run cancelled before task start")
        self.name = name
        self.cache_key = cache_key
        self.store = store or flow_ctx.result_store or default_result_store()
        self.upstream_ids, self.future = _pending_task_meta.get() or ([], None)
        _pending_task_meta.set(None)
        self.task_run_id = ""
        self.version = 0
        self.attempt = 1
        self.lease = None

    def create(self) -> None:
        self.task_run_id, self.version = self.session.create_task_run(
            task_key=self.name,
            name=self.name,
            cache_key=self.cache_key,
            upstream_task_run_ids=self.upstream_ids,
        )
        if self.future is not None:
            self.future.task_run_id = self.task_run_id

    def negotiate(
        self, tag: Optional[str], slots: int, ttl: float, retry_after: float
    ) -> tuple[bool, Any, Any]:
        should_run, self.version, extra, marker = _negotiate_running(
            self.session, self.task_run_id, self.version, self.attempt,
            tag, slots, ttl, retry_after, self.store,
        )
        if should_run:
            self.lease = extra
        return should_run, extra, marker

    @contextmanager
    def context(self) -> typing.Iterator[TaskRunContext]:
        context = TaskRunContext(self.session, self.task_run_id, self.name, self.attempt)
        token = _current_task.set(context)
        try:
            yield context
        finally:
            _current_task.reset(token)

    def release(self) -> None:
        if self.lease is not None:
            guard, self.lease = self.lease, None
            try:
                guard.release()
            except Exception:
                pass

    def cancel(self, exc: BaseException) -> None:
        self.release()
        if self.task_run_id:
            _cancel_task(self.session, self.task_run_id, self.version, str(exc) or type(exc).__name__)

    def fail(self, retries: int, delay: float, exc: BaseException) -> tuple[bool, float]:
        self.release()
        retry, self.version, self.attempt, wait = _handle_task_failure(
            self.session, self.task_run_id, self.version, self.attempt, retries, delay, exc,
        )
        return retry, wait

    def complete(self, value: Any, context: TaskRunContext, persist: bool) -> None:
        try:
            _persist_and_complete(
                self.session, self.task_run_id, self.name, self.version, value,
                context, self.cache_key, persist, self.store,
            )
        except Exception as exc:
            try:
                self.session.propose_task_state(
                    self.task_run_id, self.version, "failed", str(exc) or type(exc).__name__, None, "{}"
                )
            except Exception:
                pass
            raise


def _validate_delay(name: str, seconds: float, bits: int = 64) -> None:
    """Check the millisecond wire range before a task can enter Running."""
    if (isinstance(seconds, bool) or not isinstance(seconds, (int, float))
            or not -(1 << bits) < seconds * 1000 < (1 << bits)):
        raise ValueError(f"{name} must be a finite number of seconds in the supported range")


def task(
    name: str | F | None = None,
    retries: int = 0,
    retry_delay_seconds: float = 0.5,
    cache_key: Optional[str] = None,
    persist_result: bool = False,
    result_store: Optional[ResultStore] = None,
    concurrency_tag: Optional[str] = None,
    concurrency_slots: int = 1,
    concurrency_ttl_seconds: float = 30.0,
    concurrency_retry_after_seconds: float = 0.05,
) -> Callable[[F], F] | F:
    """Mark a sync or async function as a task using @task or @task(...)."""

    # Attempts include the initial run and must fit in the server's signed i32.
    # Keep the existing lower-bound clamping for finite numeric inputs.
    if isinstance(retries, bool) or not isinstance(retries, int) or retries > 2_147_483_646:
        raise ValueError("retries must be an integer no greater than 2147483646")
    _validate_delay("retry_delay_seconds", retry_delay_seconds)
    if concurrency_tag:
        if (isinstance(concurrency_slots, bool) or not isinstance(concurrency_slots, int)
                or concurrency_slots >= 1 << 63):
            raise ValueError("concurrency_slots must be an integer no greater than 9223372036854775807")
        _validate_delay("concurrency_ttl_seconds", concurrency_ttl_seconds, bits=63)
        _validate_delay("concurrency_retry_after_seconds", concurrency_retry_after_seconds)

    def decorator(fn: F) -> F:
        task_name = name if isinstance(name, str) and name else fn.__name__

        limits = (concurrency_tag, concurrency_slots, concurrency_ttl_seconds, concurrency_retry_after_seconds)
        slot_wait = "cancelled while awaiting concurrency slot"
        retry_wait = "cancelled while awaiting retry"

        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
                run = _TaskExecution(task_name, cache_key, result_store)
                try:
                    await _native_step(run.create)
                    while True:
                        should_run, extra, marker = await _native_step(run.negotiate, *limits)
                        if not should_run:
                            if marker is not _CONCURRENCY_DELAY:
                                return marker
                            for interval in _wait_intervals(run.session, float(extra), slot_wait):
                                await asyncio.sleep(interval)
                            continue

                        try:
                            with run.context() as context:
                                value = await fn(*args, **kwargs)
                        except _TASK_CANCELLED:
                            raise
                        except Exception as exc:
                            retry, delay = await _native_step(run.fail, retries, retry_delay_seconds, exc)
                            if not retry:
                                raise
                            for interval in _wait_intervals(run.session, delay, retry_wait):
                                await asyncio.sleep(interval)
                            continue

                        if run.lease is not None:
                            await _native_step(run.release)
                        await _native_step(run.complete, value, context, persist_result)
                        return value
                except _TASK_CANCELLED as exc:
                    await _cleanup(asyncio.to_thread(run.cancel, exc))
                    raise

            wrapper: Any = async_wrapper
        else:

            @functools.wraps(fn)
            def sync_wrapper(*args: Any, **kwargs: Any) -> Any:
                run = _TaskExecution(task_name, cache_key, result_store)
                try:
                    run.create()
                    while True:
                        should_run, extra, marker = run.negotiate(*limits)
                        if not should_run:
                            if marker is not _CONCURRENCY_DELAY:
                                return marker
                            for interval in _wait_intervals(run.session, float(extra), slot_wait):
                                time.sleep(interval)
                            continue

                        try:
                            with run.context() as context:
                                value = fn(*args, **kwargs)
                        except _TASK_CANCELLED:
                            raise
                        except Exception as exc:
                            retry, delay = run.fail(retries, retry_delay_seconds, exc)
                            if not retry:
                                raise
                            for interval in _wait_intervals(run.session, delay, retry_wait):
                                time.sleep(interval)
                            continue

                        run.release()
                        run.complete(value, context, persist_result)
                        return value
                except _TASK_CANCELLED as exc:
                    run.cancel(exc)
                    raise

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

        wrapper._rustflow_task = task_name
        wrapper.submit = submit
        wrapper.map = map_items
        return wrapper  # type: ignore[return-value]

    return decorator(name) if callable(name) else decorator
