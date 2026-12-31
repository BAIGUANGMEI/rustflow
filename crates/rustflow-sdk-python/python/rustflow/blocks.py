"""Typed configuration Block client & convenience wrappers backed by encrypted server storage."""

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


def list_block_types(
    *, api_url: Optional[str] = None, api_key: Optional[str] = None, workspace: Optional[str] = None
) -> list[dict[str, Any]]:
    endpoint, token, ws = _resolve_endpoint(api_url, api_key, workspace)
    return _http_json("GET", f"{endpoint}/api/v1/block-types", token, workspace=ws).get("block_types", [])


def save_block(
    block_type_slug: str,
    name: str,
    data: dict[str, Any],
    *,
    description: Optional[str] = None,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> dict[str, Any]:
    endpoint, token, ws = _resolve_endpoint(api_url, api_key, workspace)
    payload = {
        "block_type_slug": block_type_slug,
        "name": name,
        "data": data,
        "description": description,
    }
    return _http_json("POST", f"{endpoint}/api/v1/blocks", token, payload, workspace=ws)["block"]


def load_block(
    block_type_slug: str,
    name: str,
    *,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> dict[str, Any]:
    endpoint, token, ws = _resolve_endpoint(api_url, api_key, workspace)
    t_seg = urllib.parse.quote(block_type_slug, safe="")
    n_seg = urllib.parse.quote(name, safe="")
    return _http_json("GET", f"{endpoint}/api/v1/blocks/{t_seg}/{n_seg}", token, workspace=ws)["block"]


def delete_block(
    block_type_slug: str,
    name: str,
    *,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> bool:
    endpoint, token, ws = _resolve_endpoint(api_url, api_key, workspace)
    t_seg = urllib.parse.quote(block_type_slug, safe="")
    n_seg = urllib.parse.quote(name, safe="")
    return bool(_http_json("DELETE", f"{endpoint}/api/v1/blocks/{t_seg}/{n_seg}", token, workspace=ws).get("deleted"))


class Block:
    """Base typed Block wrapper."""

    block_type_slug: str = ""

    def __init__(self, name: str, data: dict[str, Any], description: Optional[str] = None) -> None:
        self.name = name
        self.data = data
        self.description = description

    def save(
        self,
        *,
        api_url: Optional[str] = None,
        api_key: Optional[str] = None,
        workspace: Optional[str] = None,
    ) -> dict[str, Any]:
        return save_block(
            self.block_type_slug,
            self.name,
            self.data,
            description=self.description,
            api_url=api_url,
            api_key=api_key,
            workspace=workspace,
        )

    @classmethod
    def load(
        cls,
        name: str,
        *,
        api_url: Optional[str] = None,
        api_key: Optional[str] = None,
        workspace: Optional[str] = None,
    ) -> Block:
        doc = load_block(cls.block_type_slug, name, api_url=api_url, api_key=api_key, workspace=workspace)
        return cls(name=doc["name"], data=doc["data"], description=doc.get("description"))


class SecretCredential(Block):
    block_type_slug = "secret-credential"


class PostgresConnector(Block):
    block_type_slug = "postgres-connector"


class AwsCredentials(Block):
    block_type_slug = "aws-credentials"


class SlackWebhook(Block):
    block_type_slug = "slack-webhook"


class S3Bucket(Block):
    block_type_slug = "s3-bucket"
