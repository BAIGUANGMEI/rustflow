"""Pluggable JSON result stores for automatic task persistence and cache hydration."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Optional
from urllib.parse import quote, unquote, urlparse
from urllib.request import url2pathname

from .exceptions import RustflowError


def _safe_key(raw: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", raw).strip("_") or "result"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]
    return f"{cleaned[:64]}-{digest}"


def _decode_result(payload: bytes, uri: str) -> Any:
    try:
        envelope = json.loads(payload)
    except (TypeError, ValueError, RecursionError) as exc:
        raise RustflowError(f"Invalid JSON result at {uri}") from exc
    if not isinstance(envelope, dict) or envelope.get("format") != "json" or "value" not in envelope:
        raise RustflowError(f"Invalid result envelope at {uri}")
    return envelope["value"]


class ResultStore(ABC):
    """Abstract storage backend mapping opaque URIs to serialized Python values."""

    @abstractmethod
    def supports(self, uri: str) -> bool:
        """Returns True if this store can read `uri`."""

    @abstractmethod
    def put(self, key: str, value: Any) -> str:
        """Persists `value` under `key` and returns its URI."""

    @abstractmethod
    def get(self, uri: str) -> Any:
        """Loads and deserializes the value previously saved at `uri`."""


class LocalResultStore(ResultStore):
    """Filesystem-backed JSON result store emitting `file://` URIs."""

    def __init__(self, root_dir: str | Path) -> None:
        self.root_dir = Path(root_dir).resolve()
        self.root_dir.mkdir(parents=True, exist_ok=True)

    def supports(self, uri: str) -> bool:
        return uri.startswith("file://")

    def put(self, key: str, value: Any) -> str:
        path = self.root_dir / f"{_safe_key(key)}.json"
        envelope = {"format": "json", "value": value}
        payload = json.dumps(envelope, default=str)
        fd, tmp_name = tempfile.mkstemp(dir=self.root_dir, prefix=".tmp-", suffix=".json")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
            os.replace(tmp_name, path)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        return path.as_uri()

    def get(self, uri: str) -> Any:
        try:
            parsed = urlparse(uri)
            if (parsed.scheme != "file" or parsed.netloc not in ("", "localhost")
                    or parsed.query or parsed.fragment):
                raise ValueError("expected a local file URI")
            # url2pathname already percent-decodes. Decode exactly once, even for literal %25.
            local_path = Path(url2pathname(parsed.path)).resolve()
        except (ValueError, OSError, RuntimeError) as exc:
            raise RustflowError(f"LocalResultStore cannot read URI: {uri}") from exc
        try:
            local_path.relative_to(self.root_dir)
        except ValueError as exc:
            raise RustflowError(f"LocalResultStore path escapes root_dir: {uri}") from exc
        try:
            payload = local_path.read_bytes()
        except OSError as exc:
            raise RustflowError(f"Failed to read result at {uri}") from exc
        return _decode_result(payload, uri)


class S3ResultStore(ResultStore):
    """S3-compatible JSON result store emitting `s3://bucket/key` URIs.

    Accepts an injected boto3-compatible `client` for unit testing or custom endpoints.
    """

    def __init__(
        self,
        bucket: str,
        prefix: str = "rustflow-results/",
        client: Any = None,
    ) -> None:
        self.bucket = bucket
        self.prefix = prefix.strip("/") + "/" if prefix.strip("/") else ""
        self._client = client

    def _get_client(self) -> Any:
        if self._client is None:
            try:
                import boto3  # type: ignore[import-not-found]
            except ImportError as exc:
                raise RustflowError(
                    "boto3 is required for S3ResultStore; install `boto3` or pass a compatible client"
                ) from exc
            self._client = boto3.client("s3")
        return self._client

    def _object_key(self, uri: str) -> Optional[str]:
        try:
            parsed = urlparse(uri)
            if parsed.scheme != "s3" or parsed.netloc != self.bucket or parsed.query or parsed.fragment:
                return None
            raw = parsed.path.removeprefix("/")
            # Older stores emitted literal prefixes, including percent escapes.
            key = raw if raw.startswith(self.prefix) and "%" in self.prefix else unquote(raw, errors="strict")
        except ValueError:
            return None
        if not key.startswith(self.prefix) or key == self.prefix or ".." in key.split("/"):
            return None
        return key

    def supports(self, uri: str) -> bool:
        return self._object_key(uri) is not None

    def put(self, key: str, value: Any) -> str:
        object_key = f"{self.prefix}{_safe_key(key)}.json"
        payload = json.dumps({"format": "json", "value": value}, default=str).encode("utf-8")
        self._get_client().put_object(
            Bucket=self.bucket,
            Key=object_key,
            Body=payload,
            ContentType="application/json",
        )
        return f"s3://{self.bucket}/{quote(object_key, safe='/')}"

    def get(self, uri: str) -> Any:
        object_key = self._object_key(uri)
        if object_key is None:
            raise RustflowError(f"S3ResultStore cannot read URI: {uri}")
        try:
            client = self._get_client()
            body = client.get_object(Bucket=self.bucket, Key=object_key)["Body"]
            try:
                payload = body.read()
            finally:
                body.close()
        except RustflowError:
            raise
        except Exception as exc:
            raise RustflowError(f"Failed to read result at {uri}") from exc
        return _decode_result(payload, uri)


def default_result_store() -> Optional[ResultStore]:
    """Resolves the process-default result store from `RUSTFLOW_RESULT_DIR`."""
    raw = os.environ.get("RUSTFLOW_RESULT_DIR", "").strip()
    if raw:
        return LocalResultStore(raw)
    return None
