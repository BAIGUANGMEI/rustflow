"""Visual artifact helpers (markdown, table, link, progress) for rustflow flows & tasks."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional

from .context import _current_flow, _current_task
from .exceptions import RustflowError

DEFAULT_API_URL = "http://127.0.0.1:4200"


def _resolve_endpoint(
    api_url: Optional[str], api_key: Optional[str], workspace: Optional[str] = None
) -> tuple[str, Optional[str], Optional[str]]:
    flow_ctx = _current_flow.get()
    endpoint = (
        api_url
        or (flow_ctx.api_url if flow_ctx is not None else None)
        or os.environ.get("RUSTFLOW_API_URL")
        or DEFAULT_API_URL
    ).rstrip("/")
    token = (
        api_key
        if api_key is not None
        else ((flow_ctx.api_key if flow_ctx is not None else None) or os.environ.get("RUSTFLOW_API_KEY"))
    )
    token = token.strip() if token and token.strip() else None
    ws = (
        workspace
        if workspace is not None
        else ((flow_ctx.workspace if flow_ctx is not None else None) or os.environ.get("RUSTFLOW_WORKSPACE"))
    )
    ws = ws.strip() if ws and ws.strip() else None
    return endpoint, token, ws


def _http_json(
    method: str,
    url: str,
    api_key: Optional[str],
    body: Optional[dict[str, Any]] = None,
    workspace: Optional[str] = None,
) -> dict[str, Any]:
    headers: dict[str, str] = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    if workspace:
        headers["X-Rustflow-Workspace"] = workspace
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        body_text = exc.read().decode("utf-8", errors="replace").strip()
        raise RustflowError(f"HTTP {exc.code}: {body_text or exc.reason}") from exc


def _create_artifact(
    kind: str,
    data: dict[str, Any],
    *,
    key: Optional[str] = None,
    description: Optional[str] = None,
    flow_run_id: Optional[str] = None,
    task_run_id: Optional[str] = None,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> dict[str, Any]:
    flow_ctx = _current_flow.get()
    task_ctx = _current_task.get()
    endpoint, token, ws = _resolve_endpoint(api_url, api_key, workspace)
    payload = {
        "key": key,
        "kind": kind,
        "flow_run_id": flow_run_id or (flow_ctx.flow_run_id if flow_ctx else None),
        "task_run_id": task_run_id or (task_ctx.task_run_id if task_ctx else None),
        "description": description,
        "data": data,
    }
    resp = _http_json("POST", f"{endpoint}/api/v1/artifacts", token, payload, workspace=ws)
    return resp["artifact"]


def create_markdown_artifact(
    markdown: str,
    *,
    key: Optional[str] = None,
    description: Optional[str] = None,
    flow_run_id: Optional[str] = None,
    task_run_id: Optional[str] = None,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> dict[str, Any]:
    return _create_artifact(
        "markdown",
        {"markdown": markdown},
        key=key,
        description=description,
        flow_run_id=flow_run_id,
        task_run_id=task_run_id,
        api_url=api_url,
        api_key=api_key,
        workspace=workspace,
    )


def create_table_artifact(
    table: list[dict[str, Any]],
    *,
    key: Optional[str] = None,
    description: Optional[str] = None,
    flow_run_id: Optional[str] = None,
    task_run_id: Optional[str] = None,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> dict[str, Any]:
    return _create_artifact(
        "table",
        {"rows": table},
        key=key,
        description=description,
        flow_run_id=flow_run_id,
        task_run_id=task_run_id,
        api_url=api_url,
        api_key=api_key,
        workspace=workspace,
    )


def create_link_artifact(
    link: str,
    *,
    link_text: Optional[str] = None,
    key: Optional[str] = None,
    description: Optional[str] = None,
    flow_run_id: Optional[str] = None,
    task_run_id: Optional[str] = None,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> dict[str, Any]:
    return _create_artifact(
        "link",
        {"link": link, "link_text": link_text or link},
        key=key,
        description=description,
        flow_run_id=flow_run_id,
        task_run_id=task_run_id,
        api_url=api_url,
        api_key=api_key,
        workspace=workspace,
    )


def create_progress_artifact(
    progress: float,
    *,
    key: Optional[str] = None,
    description: Optional[str] = None,
    flow_run_id: Optional[str] = None,
    task_run_id: Optional[str] = None,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> dict[str, Any]:
    clamped = max(0.0, min(100.0, float(progress)))
    return _create_artifact(
        "progress",
        {"progress": clamped},
        key=key,
        description=description,
        flow_run_id=flow_run_id,
        task_run_id=task_run_id,
        api_url=api_url,
        api_key=api_key,
        workspace=workspace,
    )


def list_artifacts(
    *,
    flow_run_id: Optional[str] = None,
    key: Optional[str] = None,
    kind: Optional[str] = None,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> list[dict[str, Any]]:
    endpoint, token, ws = _resolve_endpoint(api_url, api_key, workspace)
    params: dict[str, str] = {}
    if flow_run_id:
        params["flow_run_id"] = flow_run_id
    if key:
        params["key"] = key
    if kind:
        params["kind"] = kind
    qs = f"?{urllib.parse.urlencode(params)}" if params else ""
    resp = _http_json("GET", f"{endpoint}/api/v1/artifacts{qs}", token, workspace=ws)
    return resp.get("artifacts", [])
