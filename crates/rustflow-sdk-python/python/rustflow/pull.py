"""Declarative deployment pull_steps executor (Git, S3, HTTP archive, set_working_directory)."""

from __future__ import annotations

import base64
import io
import os
import re
import subprocess
import sys
import tarfile
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path
from typing import Any, Optional

from .blocks import AwsCredentials, S3Bucket, SecretCredential
from .exceptions import RustflowError


def git_clone_step(
    repository: str,
    *,
    branch: Optional[str] = None,
    commit: Optional[str] = None,
    directory: Optional[str] = None,
    credentials_block: Optional[str] = None,
) -> dict[str, Any]:
    step: dict[str, Any] = {"kind": "git_clone", "repository": repository}
    if branch:
        step["branch"] = branch
    if commit:
        step["commit"] = commit
    if directory:
        step["directory"] = directory
    if credentials_block:
        step["credentials_block"] = credentials_block
    return step


def s3_pull_step(
    *,
    bucket: Optional[str] = None,
    prefix: str = "",
    s3_bucket_block: Optional[str] = None,
    credentials_block: Optional[str] = None,
    directory: Optional[str] = None,
) -> dict[str, Any]:
    step: dict[str, Any] = {"kind": "s3_pull", "prefix": prefix}
    if bucket:
        step["bucket"] = bucket
    if s3_bucket_block:
        step["s3_bucket_block"] = s3_bucket_block
    if credentials_block:
        step["credentials_block"] = credentials_block
    if directory:
        step["directory"] = directory
    return step


def http_archive_step(
    url: str,
    *,
    credentials_block: Optional[str] = None,
    directory: Optional[str] = None,
) -> dict[str, Any]:
    step: dict[str, Any] = {"kind": "http_archive", "url": url}
    if credentials_block:
        step["credentials_block"] = credentials_block
    if directory:
        step["directory"] = directory
    return step


def set_working_directory_step(directory: str) -> dict[str, Any]:
    return {"kind": "set_working_directory", "directory": directory}


def _resolve_within(root: Path, rel: str) -> Path:
    root_resolved = root.resolve()
    candidate = (root_resolved / rel).resolve()
    try:
        candidate.relative_to(root_resolved)
    except ValueError as exc:
        raise RustflowError(f"path escapes pull workspace root: {rel!r}") from exc
    return candidate


def _safe_extract_zip(data: bytes, target_dir: Path) -> None:
    target_resolved = target_dir.resolve()
    target_resolved.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        for member in zf.infolist():
            dest = (target_resolved / member.filename).resolve()
            try:
                dest.relative_to(target_resolved)
            except ValueError as exc:
                raise RustflowError(
                    f"unsafe archive member escapes target dir: {member.filename!r}"
                ) from exc
        zf.extractall(target_resolved)


def _safe_extract_tar(data: bytes, target_dir: Path) -> None:
    target_resolved = target_dir.resolve()
    target_resolved.mkdir(parents=True, exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:*") as tf:
        members = tf.getmembers()
        for member in members:
            dest = (target_resolved / member.name).resolve()
            try:
                dest.relative_to(target_resolved)
            except ValueError as exc:
                raise RustflowError(
                    f"unsafe archive member escapes target dir: {member.name!r}"
                ) from exc
            if member.issym() or member.islnk():
                raise RustflowError(
                    f"unsafe symlink/hardlink archive member rejected: {member.name!r}"
                )
            if not (member.isfile() or member.isdir()):
                raise RustflowError(
                    f"unsafe special file archive member rejected: {member.name!r}"
                )
            member.mode &= ~0o7000
        if sys.version_info >= (3, 12):
            tf.extractall(target_resolved, members=members, filter="data")
        else:
            tf.extractall(target_resolved, members=members)


def _extract_archive_bytes(data: bytes, hint: str, target_dir: Path) -> bool:
    path_low = urllib.parse.urlparse(hint).path.lower()
    if path_low.endswith(".zip"):
        _safe_extract_zip(data, target_dir)
        return True
    if path_low.endswith((".tar.gz", ".tgz", ".tar")):
        _safe_extract_tar(data, target_dir)
        return True
    if zipfile.is_zipfile(io.BytesIO(data)):
        _safe_extract_zip(data, target_dir)
        return True
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:*"):
            pass
    except (tarfile.TarError, EOFError, OSError):
        return False
    _safe_extract_tar(data, target_dir)
    return True


def _load_secret_value(
    block_name: str, api_url: Optional[str], api_key: Optional[str]
) -> str:
    blk = SecretCredential.load(block_name, api_url=api_url, api_key=api_key)
    val = blk.data.get("value")
    if not isinstance(val, str) or not val:
        raise RustflowError(f"secret-credential block `{block_name}` missing non-empty `value`")
    return val


def _run_git(
    args: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    secrets: tuple[str, ...] = (),
) -> None:
    res = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    if res.returncode != 0:
        msg = (res.stderr or res.stdout or f"git exit {res.returncode}").strip()
        for tok in secrets:
            if tok:
                msg = msg.replace(tok, "***")
        raise RustflowError(f"git command failed: {msg}")


def _validate_git_ref_arg(label: str, value: str) -> str:
    cleaned = value.strip()
    if not cleaned or cleaned.startswith("-"):
        raise RustflowError(f"invalid git {label}: {value!r}")
    return cleaned


def _exec_git_clone(
    step: dict[str, Any],
    root: Path,
    cwd: Path,
    api_url: Optional[str],
    api_key: Optional[str],
) -> Path:
    repo = str(step.get("repository") or "").strip()
    if not repo:
        raise RustflowError("git_clone pull step requires `repository`")
    if repo.startswith("-"):
        raise RustflowError(f"unsafe git repository argument rejected: {repo!r}")
    if re.match(r"^[A-Za-z0-9+.-]+::", repo):
        raise RustflowError(f"git remote helper syntax rejected: {repo!r}")
    branch = _validate_git_ref_arg("branch", str(step["branch"])) if step.get("branch") else None
    commit = _validate_git_ref_arg("commit", str(step["commit"])) if step.get("commit") else None
    directory = step.get("directory")
    creds_block = step.get("credentials_block")

    dest = _resolve_within(root, directory) if directory else _resolve_within(root, "repo")
    dest.parent.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"
    secrets: tuple[str, ...] = ()
    if creds_block:
        secret = _load_secret_value(str(creds_block), api_url, api_key)
        if "\r" in secret or "\n" in secret:
            raise RustflowError("git credentials secret must not contain newlines")
        basic = base64.b64encode(f"x-access-token:{secret}".encode("utf-8")).decode("ascii")
        secrets = (secret, basic)
        parsed_repo = urllib.parse.urlparse(repo)
        if parsed_repo.scheme in ("http", "https") and parsed_repo.netloc:
            # Scope credentials to the target repository origin so redirects/submodules never leak them.
            count = int(env.get("GIT_CONFIG_COUNT", "0"))
            origin = f"{parsed_repo.scheme}://{parsed_repo.netloc}"
            env["GIT_CONFIG_COUNT"] = str(count + 1)
            env[f"GIT_CONFIG_KEY_{count}"] = f"http.{origin}.extraHeader"
            env[f"GIT_CONFIG_VALUE_{count}"] = f"Authorization: Basic {basic}"

    clone_args = ["clone"]
    if branch and not commit:
        clone_args.extend(["--depth", "1", "--branch", branch])
    clone_args.extend(["--", repo, str(dest)])
    _run_git(clone_args, cwd=cwd, env=env, secrets=secrets)

    if commit:
        _run_git(["checkout", "--detach", commit], cwd=dest, env=env, secrets=secrets)
    elif branch:
        _run_git(["checkout", branch], cwd=dest, env=env, secrets=secrets)
    return dest


class _SameOriginAuthRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Any:
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is None:
            return None
        old_p = urllib.parse.urlparse(req.full_url)
        new_p = urllib.parse.urlparse(newurl)
        if (old_p.scheme, old_p.netloc) != (new_p.scheme, new_p.netloc):
            for hdr_name in ("Authorization", "authorization"):
                redirected.headers.pop(hdr_name, None)
                redirected.unredirected_hdrs.pop(hdr_name, None)
        return redirected


def _exec_http_archive(
    step: dict[str, Any],
    root: Path,
    cwd: Path,
    api_url: Optional[str],
    api_key: Optional[str],
) -> Path:
    url = str(step.get("url") or "").strip()
    if not url.lower().startswith(("http://", "https://")):
        raise RustflowError(f"http_archive requires http/https URL, got {url!r}")
    directory = step.get("directory")
    creds_block = step.get("credentials_block")
    dest = _resolve_within(root, directory) if directory else cwd
    dest.mkdir(parents=True, exist_ok=True)

    secret: Optional[str] = None
    req = urllib.request.Request(url, method="GET")
    if creds_block:
        secret = _load_secret_value(str(creds_block), api_url, api_key)
        if "\r" in secret or "\n" in secret:
            raise RustflowError("http_archive credentials secret must not contain newlines")
        req.add_unredirected_header("Authorization", f"Bearer {secret}")

    opener = urllib.request.build_opener(_SameOriginAuthRedirectHandler())
    try:
        with opener.open(req, timeout=120) as resp:
            payload = resp.read()
    except urllib.error.HTTPError as exc:
        msg = f"HTTP {exc.code} fetching archive {url}"
        if secret:
            msg = msg.replace(secret, "***")
        raise RustflowError(msg) from exc

    if not _extract_archive_bytes(payload, url, dest):
        raise RustflowError(f"unsupported archive format for {url!r} (expected .zip or .tar.gz/.tgz)")
    return dest


def _exec_s3_pull(
    step: dict[str, Any],
    root: Path,
    cwd: Path,
    api_url: Optional[str],
    api_key: Optional[str],
    s3_client: Any = None,
) -> Path:
    bucket_name = step.get("bucket")
    prefix = str(step.get("prefix") or "")
    region: Optional[str] = None
    endpoint_url: Optional[str] = None

    bucket_block_name = step.get("s3_bucket_block")
    if bucket_block_name:
        blk = S3Bucket.load(str(bucket_block_name), api_url=api_url, api_key=api_key)
        bucket_name = bucket_name or blk.data.get("bucket")
        if not prefix:
            prefix = str(blk.data.get("prefix") or "")
        region = blk.data.get("region")
        endpoint_url = blk.data.get("endpoint_url")

    if not bucket_name:
        raise RustflowError("s3_pull requires `bucket` or `s3_bucket_block`")

    client = s3_client
    if client is None:
        try:
            import boto3  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RustflowError(
                "boto3 is required for s3_pull; install `boto3` or use git_clone/http_archive"
            ) from exc
        kwargs: dict[str, Any] = {}
        creds_block_name = step.get("credentials_block")
        if creds_block_name:
            creds = AwsCredentials.load(str(creds_block_name), api_url=api_url, api_key=api_key)
            kwargs["aws_access_key_id"] = creds.data.get("access_key_id")
            kwargs["aws_secret_access_key"] = creds.data.get("secret_access_key")
            if creds.data.get("session_token"):
                kwargs["aws_session_token"] = creds.data["session_token"]
            region = region or creds.data.get("region")
        if region:
            kwargs["region_name"] = region
        if endpoint_url:
            kwargs["endpoint_url"] = endpoint_url
        client = boto3.client("s3", **kwargs)

    directory = step.get("directory")
    dest = _resolve_within(root, directory) if directory else cwd
    dest.mkdir(parents=True, exist_ok=True)

    # Single archive object key vs prefix sync.
    if prefix.lower().endswith((".zip", ".tar.gz", ".tgz", ".tar")):
        obj = client.get_object(Bucket=bucket_name, Key=prefix)
        data = obj["Body"].read()
        _extract_archive_bytes(data, prefix, dest)
        return dest

    clean_prefix = prefix.lstrip("/")
    dir_prefix = clean_prefix if (not clean_prefix or clean_prefix.endswith("/")) else f"{clean_prefix}/"
    token: Optional[str] = None
    while True:
        list_kwargs: dict[str, Any] = {"Bucket": bucket_name, "Prefix": clean_prefix}
        if token:
            list_kwargs["ContinuationToken"] = token
        resp = client.list_objects_v2(**list_kwargs)
        for item in resp.get("Contents", []):
            key = item["Key"]
            if key.endswith("/"):
                continue
            if clean_prefix and key != clean_prefix and not key.startswith(dir_prefix):
                continue
            rel = key[len(dir_prefix) :].lstrip("/") if (clean_prefix and key.startswith(dir_prefix)) else (
                Path(key).name if (clean_prefix and key == clean_prefix) else key
            )
            if not rel:
                rel = Path(key).name
            out_path = _resolve_within(dest, rel)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            obj = client.get_object(Bucket=bucket_name, Key=key)
            out_path.write_bytes(obj["Body"].read())
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return dest


def execute_pull_steps(
    steps: list[dict[str, Any]],
    *,
    base_dir: Path,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    s3_client: Any = None,
) -> Path:
    """Executes declarative pull steps into `base_dir` and returns the resolved working directory."""
    root = base_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    cwd = root
    for step in steps:
        if not isinstance(step, dict):
            raise RustflowError(f"invalid pull step (expected object): {step!r}")
        kind = str(step.get("kind") or "").strip().lower()
        if kind == "git_clone":
            cwd = _exec_git_clone(step, root, cwd, api_url, api_key)
        elif kind == "http_archive":
            cwd = _exec_http_archive(step, root, cwd, api_url, api_key)
        elif kind == "s3_pull":
            cwd = _exec_s3_pull(step, root, cwd, api_url, api_key, s3_client=s3_client)
        elif kind == "set_working_directory":
            rel = str(step.get("directory") or "").strip()
            if not rel:
                raise RustflowError("set_working_directory requires non-empty `directory`")
            cwd = _resolve_within(cwd, rel)
            if not cwd.exists():
                raise RustflowError(f"set_working_directory target does not exist: {rel!r}")
        else:
            raise RustflowError(f"unknown pull step kind: {kind!r}")
    return cwd
