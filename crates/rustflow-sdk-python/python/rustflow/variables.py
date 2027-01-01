"""HTTP helpers for managing rustflow Variables and encrypted Secrets."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional

from .context import _current_flow
from .exceptions import RustflowError

DEFAULT_API_URL = "http://127.0.0.1:4200"


def _resolve_endpoint(
    api_url: Optional[str], api_key: Optional[str], workspace: Optional[str] = None
) -> tuple[str, Optional[str], Optional[str]]:
    ctx = _current_flow.get()
    url = api_url or (ctx.api_url if ctx is not None else None) or os.environ.get("RUSTFLOW_API_URL") or DEFAULT_API_URL
    key = api_key if api_key is not None else (ctx.api_key if ctx is not None else os.environ.get("RUSTFLOW_API_KEY"))
    ws = workspace if workspace is not None else ((ctx.workspace if ctx is not None else None) or os.environ.get("RUSTFLOW_WORKSPACE"))
    clean_ws = ws.strip() if ws and ws.strip() else None
    return url.rstrip("/"), (key.strip() if key and key.strip() else None), clean_ws


def _request_json(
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
        # Keep the request close to the compact UTF-8 size enforced by storage.
        data = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"error": raw}
        return exc.code, payload


def get_variable(
    key: str,
    default: Any = None,
    *,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> Any:
    """Fetches a variable value by key (returns `default` when not found)."""
    base, token, ws = _resolve_endpoint(api_url, api_key, workspace)
    encoded = urllib.parse.quote(key, safe="")
    status, payload = _request_json("GET", f"{base}/api/v1/variables/{encoded}", token, workspace=ws)
    if status == 404:
        return default
    if status >= 400:
        msg = payload.get("error") if isinstance(payload, dict) else str(payload)
        raise RustflowError(f"get_variable({key!r}) failed ({status}): {msg}")
    return payload["variable"]["value"]


def set_variable(
    key: str,
    value: Any,
    *,
    is_secret: bool = False,
    description: Optional[str] = None,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> dict[str, Any]:
    """Creates or updates a variable or encrypted secret on the server."""
    base, token, ws = _resolve_endpoint(api_url, api_key, workspace)
    body = {
        "key": key,
        "value": value,
        "is_secret": is_secret,
        "description": description,
    }
    status, payload = _request_json("POST", f"{base}/api/v1/variables", token, body=body, workspace=ws)
    if status >= 400:
        msg = payload.get("error") if isinstance(payload, dict) else str(payload)
        raise RustflowError(f"set_variable({key!r}) failed ({status}): {msg}")
    return payload["variable"]


def delete_variable(
    key: str,
    *,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> bool:
    """Deletes a variable by key. Returns True if deleted, False if absent."""
    base, token, ws = _resolve_endpoint(api_url, api_key, workspace)
    encoded = urllib.parse.quote(key, safe="")
    status, payload = _request_json("DELETE", f"{base}/api/v1/variables/{encoded}", token, workspace=ws)
    if status == 404:
        return False
    if status >= 400:
        msg = payload.get("error") if isinstance(payload, dict) else str(payload)
        raise RustflowError(f"delete_variable({key!r}) failed ({status}): {msg}")
    return bool(payload.get("deleted"))
