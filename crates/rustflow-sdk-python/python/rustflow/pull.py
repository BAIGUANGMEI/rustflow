"""Declarative deployment pull_steps executor (Git, S3, HTTP archive, set_working_directory)."""

from __future__ import annotations

import base64
from contextlib import closing, contextmanager
import http.client
import io
import ipaddress
import os
import re
import socket
import ssl
import subprocess
import tarfile
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path
from typing import Any, BinaryIO, Iterator, Optional

from .blocks import AwsCredentials, S3Bucket, SecretCredential
from .exceptions import RustflowError

MAX_ARCHIVE_DOWNLOAD_BYTES = 100 * 1024 * 1024
MAX_ARCHIVE_EXTRACTED_BYTES = 512 * 1024 * 1024
MAX_ARCHIVE_FILES = 10_000
_DOWNLOAD_CHUNK_BYTES = 64 * 1024


def _download_limits(step: dict[str, Any]) -> tuple[int, int]:
    def limit(name: str, ceiling: int) -> int:
        value = step.get(name)
        if value is None:
            return ceiling
        if type(value) is not int or not 1 <= value <= ceiling:
            raise RustflowError(f"{name} must be an integer between 1 and {ceiling}")
        return value

    return limit("max_bytes", MAX_ARCHIVE_DOWNLOAD_BYTES), limit("max_files", MAX_ARCHIVE_FILES)


def _with_limits(
    step: dict[str, Any], max_bytes: Optional[int], max_files: Optional[int]
) -> dict[str, Any]:
    if max_bytes is not None:
        step["max_bytes"] = max_bytes
    if max_files is not None:
        step["max_files"] = max_files
    _download_limits(step)
    return step


def _validate_deployment_step(step: dict[str, Any], index: int) -> None:
    """Check the persisted form without resolving a host or loading credentials."""
    location = f"pull_steps[{index}]"
    kind = step["kind"]

    def text(field: str, required: bool = False) -> str:
        value = step.get(field)
        if value is None and not required:
            return ""
        if not isinstance(value, str) or (required and not value.strip()):
            expected = "a non-empty string" if required else "a string or null"
            raise RustflowError(f"{location}.{field} must be {expected}")
        return value.strip()

    if kind in ("set_working_directory", "git_clone"):
        for field in ("max_bytes", "max_files"):
            if step.get(field) is not None:
                raise RustflowError(f"{location}.{field} only applies to HTTP and S3 downloads")
    text("directory", required=kind == "set_working_directory")
    if kind == "set_working_directory":
        return
    text("credentials_block")
    if kind == "git_clone":
        text("repository", required=True)
        text("branch")
        text("commit")
        return
    if kind == "s3_pull":
        bucket = text("bucket")
        block = text("s3_bucket_block")
        if not bucket and not block:
            raise RustflowError(f"{location} requires bucket or s3_bucket_block")
        if not isinstance(step.get("prefix", ""), str):
            raise RustflowError(f"{location}.prefix must be a string")
    elif kind == "http_archive":
        url = text("url", required=True)
        try:
            parsed = urllib.parse.urlsplit(url)
            valid = (
                parsed.scheme in ("http", "https")
                and bool(parsed.hostname)
                and not any(ch.isspace() for ch in parsed.netloc)
                and parsed.port != 0
            )
        except ValueError:
            valid = False
        if not valid:
            raise RustflowError(f"{location}.url requires an HTTP(S) URL with a host")
        if step.get("allow_private_network", False) is not False:
            raise RustflowError(
                f"{location}.allow_private_network is local-only. "
                "Private network access must be configured by the worker operator."
            )
    else:
        raise RustflowError(f"{location}.kind is not a supported pull step")
    try:
        _download_limits(step)
    except RustflowError as exc:
        raise RustflowError(f"{location}.{exc}") from exc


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
    max_bytes: Optional[int] = None,
    max_files: Optional[int] = None,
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
    return _with_limits(step, max_bytes, max_files)


def http_archive_step(
    url: str,
    *,
    credentials_block: Optional[str] = None,
    directory: Optional[str] = None,
    allow_private_network: bool = False,
    max_bytes: Optional[int] = None,
    max_files: Optional[int] = None,
) -> dict[str, Any]:
    step: dict[str, Any] = {"kind": "http_archive", "url": url}
    if credentials_block:
        step["credentials_block"] = credentials_block
    if directory:
        step["directory"] = directory
    if allow_private_network:
        step["allow_private_network"] = True
    return _with_limits(step, max_bytes, max_files)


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


def _is_disallowed_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(ip, ipaddress.IPv4Address):
        o = ip.packed
        return (
            ip.is_loopback
            or ip.is_private
            or ip.is_link_local
            or ip.is_unspecified
            or ip.is_multicast
            or ip.is_reserved
            or o[0] == 0
            or (o[0] == 100 and (o[1] & 0xC0) == 64)
            or (o[0] == 192 and o[1] == 0 and o[2] == 0)
            or (o[0] == 192 and o[1] == 0 and o[2] == 2)
            or (o[0] == 198 and (o[1] & 0xFE) == 18)
            or (o[0] == 198 and o[1] == 51 and o[2] == 100)
            or (o[0] == 203 and o[1] == 0 and o[2] == 113)
            or o[0] >= 240
        )
    if ip.ipv4_mapped is not None:
        return _is_disallowed_ip(ip.ipv4_mapped)
    packed = ip.packed
    s = [int.from_bytes(packed[i : i + 2], "big") for i in range(0, 16, 2)]
    return (
        ip.is_loopback
        or ip.is_private
        or ip.is_link_local
        or ip.is_unspecified
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_site_local
        or s[:6] == [0, 0, 0, 0, 0, 0]
        or (s[0] == 0x0064 and s[1] == 0xFF9B and s[2:6] == [0, 0, 0, 0])
        or (s[0] == 0x0064 and s[1] == 0xFF9B and s[2] == 0x0001)
        or (s[:4] == [0, 0, 0, 0] and s[4] == 0xFFFF and s[5] == 0)
        or s[0] == 0x2002
        or (s[0] == 0x2001 and s[1] == 0x0000)
        or (s[0] == 0x0100 and s[1:4] == [0, 0, 0])
        or (s[0] & 0xFFC0) == 0xFEC0
        or (s[0] == 0x2001 and s[1] == 0x0DB8)
    )


def _validate_pull_url(url: str, *, allow_private: bool) -> Optional[str]:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme.lower() not in ("http", "https"):
        raise RustflowError(f"http_archive requires http/https URL, got {url!r}")
    host = parsed.hostname
    if not host:
        raise RustflowError(f"http_archive URL missing host: {url!r}")
    if allow_private:
        return None
    bare = host.strip("[]")
    try:
        ip = ipaddress.ip_address(bare)
    except ValueError:
        ip = None
    if ip is not None:
        if _is_disallowed_ip(ip):
            raise RustflowError(f"http_archive target IP {ip} is blocked by SSRF policy")
        return str(ip)
    port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    try:
        infos = socket.getaddrinfo(bare, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise RustflowError(f"http_archive DNS lookup failed for {bare!r}: {exc}") from exc
    if not infos:
        raise RustflowError(f"http_archive host {bare!r} resolved to no addresses")
    first_ip: Optional[str] = None
    for info in infos:
        addr_str = info[4][0].split("%", 1)[0]
        resolved_ip = ipaddress.ip_address(addr_str)
        if _is_disallowed_ip(resolved_ip):
            raise RustflowError(
                f"http_archive target IP {resolved_ip} is blocked by SSRF policy"
            )
        if first_ip is None:
            first_ip = str(resolved_ip)
    return first_ip


def _make_pinned_http_connection(pinned_ip: str) -> type[http.client.HTTPConnection]:
    class _PinnedHTTPConnection(http.client.HTTPConnection):
        def connect(self) -> None:
            self.sock = socket.create_connection(
                (pinned_ip, self.port), self.timeout, self.source_address
            )
            if self._tunnel_host:
                self._tunnel()

    return _PinnedHTTPConnection


def _make_pinned_https_connection(pinned_ip: str) -> type[http.client.HTTPSConnection]:
    class _PinnedHTTPSConnection(http.client.HTTPSConnection):
        def connect(self) -> None:
            sock = socket.create_connection(
                (pinned_ip, self.port), self.timeout, self.source_address
            )
            if self._tunnel_host:
                self.sock = sock
                self._tunnel()
            server_hostname = self._tunnel_host or self.host.strip("[]")
            self.sock = self._context.wrap_socket(sock, server_hostname=server_hostname)

    return _PinnedHTTPSConnection


class _PinnedHTTPHandler(urllib.request.HTTPHandler):
    def __init__(self, *, allow_private: bool) -> None:
        super().__init__()
        self._allow_private = allow_private

    def http_open(self, req: Any) -> Any:
        pinned_ip = _validate_pull_url(req.full_url, allow_private=self._allow_private)
        if pinned_ip is None:
            return super().http_open(req)
        return self.do_open(_make_pinned_http_connection(pinned_ip), req)


class _PinnedHTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, *, allow_private: bool) -> None:
        super().__init__(context=ssl.create_default_context())
        self._allow_private = allow_private

    def https_open(self, req: Any) -> Any:
        pinned_ip = _validate_pull_url(req.full_url, allow_private=self._allow_private)
        if pinned_ip is None:
            return super().https_open(req)
        return self.do_open(
            _make_pinned_https_connection(pinned_ip), req, context=self._context
        )


def _copy_download(body: Any, output: BinaryIO, limit: int, label: str) -> int:
    """Stream up to the budget and read at most one extra byte to detect overflow."""
    written = 0
    while True:
        chunk = body.read(min(_DOWNLOAD_CHUNK_BYTES, limit - written + 1))
        if not chunk:
            return written
        written += len(chunk)
        if written > limit:
            raise RustflowError(f"{label} exceeds maximum size ({limit} bytes)")
        output.write(chunk)


@contextmanager
def _atomic_output(target: Path) -> Iterator[BinaryIO]:
    """Keep the previous file intact until the new file has been closed successfully."""
    temp = tempfile.NamedTemporaryFile(dir=target.parent, prefix=".rustflow-", delete=False)
    try:
        with temp:
            yield temp
        if os.name == "posix" and target.is_file():
            os.chmod(temp.name, target.stat().st_mode & 0o777)
        os.replace(temp.name, target)
    except BaseException:
        Path(temp.name).unlink(missing_ok=True)
        raise


def _safe_extract_zip(
    data: bytes,
    target_dir: Path,
    *,
    max_files: int = MAX_ARCHIVE_FILES,
    max_extracted_bytes: int = MAX_ARCHIVE_EXTRACTED_BYTES,
) -> None:
    target_resolved = target_dir.resolve()
    target_resolved.mkdir(parents=True, exist_ok=True)
    total_bytes = 0
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        members = zf.infolist()
        if len(members) > max_files:
            raise RustflowError(
                f"zip archive exceeds maximum file count ({len(members)} > {max_files})"
            )
        for member in members:
            dest = (target_resolved / member.filename).resolve()
            try:
                dest.relative_to(target_resolved)
            except ValueError as exc:
                raise RustflowError(
                    f"unsafe archive member escapes target dir: {member.filename!r}"
                ) from exc
            # Reject symlinks encoded in Unix file mode bits.
            if (member.external_attr >> 16) & 0o170000 == 0o120000:
                raise RustflowError(
                    f"unsafe symlink archive member rejected: {member.filename!r}"
                )
            if member.is_dir():
                dest.mkdir(parents=True, exist_ok=True)
                continue
            dest.parent.mkdir(parents=True, exist_ok=True)
            with zf.open(member, "r") as src, dest.open("wb") as out:
                while True:
                    chunk = src.read(_DOWNLOAD_CHUNK_BYTES)
                    if not chunk:
                        break
                    total_bytes += len(chunk)
                    if total_bytes > max_extracted_bytes:
                        raise RustflowError(
                            f"zip archive exceeds maximum extracted size ({max_extracted_bytes} bytes)"
                        )
                    out.write(chunk)


def _safe_extract_tar(
    data: bytes,
    target_dir: Path,
    *,
    max_files: int = MAX_ARCHIVE_FILES,
    max_extracted_bytes: int = MAX_ARCHIVE_EXTRACTED_BYTES,
) -> None:
    target_resolved = target_dir.resolve()
    target_resolved.mkdir(parents=True, exist_ok=True)
    total_bytes = 0
    file_count = 0
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:*") as tf:
        for member in tf:
            file_count += 1
            if file_count > max_files:
                raise RustflowError(
                    f"tar archive exceeds maximum file count (> {max_files})"
                )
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
            if member.isdir():
                dest.mkdir(parents=True, exist_ok=True)
                continue
            dest.parent.mkdir(parents=True, exist_ok=True)
            src = tf.extractfile(member)
            if src is None:
                continue
            with src, dest.open("wb") as out:
                while True:
                    chunk = src.read(_DOWNLOAD_CHUNK_BYTES)
                    if not chunk:
                        break
                    total_bytes += len(chunk)
                    if total_bytes > max_extracted_bytes:
                        raise RustflowError(
                            f"tar archive exceeds maximum extracted size ({max_extracted_bytes} bytes)"
                        )
                    out.write(chunk)


def _extract_archive_bytes(data: bytes, hint: str, target_dir: Path, *, max_files: int) -> bool:
    path_low = urllib.parse.urlparse(hint).path.lower()
    if path_low.endswith(".zip"):
        _safe_extract_zip(data, target_dir, max_files=max_files)
        return True
    if path_low.endswith((".tar.gz", ".tgz", ".tar")):
        _safe_extract_tar(data, target_dir, max_files=max_files)
        return True
    if zipfile.is_zipfile(io.BytesIO(data)):
        _safe_extract_zip(data, target_dir, max_files=max_files)
        return True
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:*"):
            pass
    except (tarfile.TarError, EOFError, OSError):
        return False
    _safe_extract_tar(data, target_dir, max_files=max_files)
    return True


def _load_secret_value(
    block_name: str,
    api_url: Optional[str],
    api_key: Optional[str],
    workspace: Optional[str] = None,
) -> str:
    blk = SecretCredential.load(
        block_name, api_url=api_url, api_key=api_key, workspace=workspace
    )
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
    workspace: Optional[str] = None,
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
    secret_list: list[str] = []
    parsed_repo = urllib.parse.urlparse(repo)
    if parsed_repo.password:
        secret_list.append(parsed_repo.password)
        unquoted_pw = urllib.parse.unquote(parsed_repo.password)
        if unquoted_pw != parsed_repo.password:
            secret_list.append(unquoted_pw)
    if creds_block:
        secret = _load_secret_value(str(creds_block), api_url, api_key, workspace=workspace)
        if "\r" in secret or "\n" in secret:
            raise RustflowError("git credentials secret must not contain newlines")
        basic = base64.b64encode(f"x-access-token:{secret}".encode("utf-8")).decode("ascii")
        secret_list.extend([secret, basic])
        if parsed_repo.scheme in ("http", "https") and parsed_repo.netloc:
            # Scope credentials to the target repository origin so redirects/submodules never leak them.
            count = int(env.get("GIT_CONFIG_COUNT", "0"))
            origin = f"{parsed_repo.scheme}://{parsed_repo.netloc}"
            env["GIT_CONFIG_COUNT"] = str(count + 1)
            env[f"GIT_CONFIG_KEY_{count}"] = f"http.{origin}.extraHeader"
            env[f"GIT_CONFIG_VALUE_{count}"] = f"Authorization: Basic {basic}"
    secrets: tuple[str, ...] = tuple(secret_list)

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
    def __init__(self, *, allow_private: bool = False) -> None:
        super().__init__()
        self._allow_private = allow_private

    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Any:
        _validate_pull_url(newurl, allow_private=self._allow_private)
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is None:
            return None
        old_p = urllib.parse.urlparse(req.full_url)
        new_p = urllib.parse.urlparse(newurl)
        if (old_p.scheme.lower(), old_p.netloc.lower()) != (new_p.scheme.lower(), new_p.netloc.lower()):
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
    workspace: Optional[str] = None,
) -> Path:
    max_download_bytes, max_files = _download_limits(step)
    url = str(step.get("url") or "").strip()
    allow_private = bool(step.get("allow_private_network")) or (
        os.environ.get("RUSTFLOW_ALLOW_PRIVATE_PULL") == "1"
    )
    _validate_pull_url(url, allow_private=allow_private)

    directory = step.get("directory")
    creds_block = step.get("credentials_block")
    dest = _resolve_within(root, directory) if directory else cwd
    dest.mkdir(parents=True, exist_ok=True)

    secret: Optional[str] = None
    req = urllib.request.Request(url, method="GET")
    if creds_block:
        secret = _load_secret_value(str(creds_block), api_url, api_key, workspace=workspace)
        if "\r" in secret or "\n" in secret:
            raise RustflowError("http_archive credentials secret must not contain newlines")
        req.add_header("Authorization", f"Bearer {secret}")

    handlers: list[urllib.request.BaseHandler] = [
        _SameOriginAuthRedirectHandler(allow_private=allow_private)
    ]
    if not allow_private:
        handlers.insert(0, urllib.request.ProxyHandler({}))
        handlers.append(_PinnedHTTPHandler(allow_private=False))
        handlers.append(_PinnedHTTPSHandler(allow_private=False))
    opener = urllib.request.build_opener(*handlers)
    buf = bytearray()
    try:
        with opener.open(req, timeout=120) as resp:
            while True:
                chunk = resp.read(min(_DOWNLOAD_CHUNK_BYTES, max_download_bytes - len(buf) + 1))
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > max_download_bytes:
                    raise RustflowError(
                        f"http_archive download exceeds maximum size ({max_download_bytes} bytes)"
                    )
    except urllib.error.HTTPError as exc:
        msg = f"HTTP {exc.code} fetching archive {url}"
        if secret:
            msg = msg.replace(secret, "***")
        raise RustflowError(msg) from exc

    if not _extract_archive_bytes(bytes(buf), url, dest, max_files=max_files):
        raise RustflowError(f"unsupported archive format for {url!r} (expected .zip or .tar.gz/.tgz)")
    return dest


def _exec_s3_pull(
    step: dict[str, Any],
    root: Path,
    cwd: Path,
    api_url: Optional[str],
    api_key: Optional[str],
    s3_client: Any = None,
    workspace: Optional[str] = None,
) -> Path:
    max_download_bytes, max_files = _download_limits(step)
    bucket_name = step.get("bucket")
    prefix = str(step.get("prefix") or "")
    region: Optional[str] = None
    endpoint_url: Optional[str] = None

    bucket_block_name = step.get("s3_bucket_block")
    if bucket_block_name:
        blk = S3Bucket.load(
            str(bucket_block_name), api_url=api_url, api_key=api_key, workspace=workspace
        )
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
            creds = AwsCredentials.load(
                str(creds_block_name), api_url=api_url, api_key=api_key, workspace=workspace
            )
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

    def _read_body_capped(body: Any, remaining_budget: int, label: str) -> bytes:
        buf = bytearray()
        with closing(body):
            while True:
                chunk = body.read(min(_DOWNLOAD_CHUNK_BYTES, remaining_budget - len(buf) + 1))
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > remaining_budget:
                    raise RustflowError(
                        f"s3_pull {label} exceeds maximum size ({remaining_budget} bytes)"
                    )
        return bytes(buf)

    # Single archive object key vs prefix sync.
    if prefix.lower().endswith((".zip", ".tar.gz", ".tgz", ".tar")):
        obj = client.get_object(Bucket=bucket_name, Key=prefix)
        data = _read_body_capped(obj["Body"], max_download_bytes, f"object {prefix!r}")
        if not _extract_archive_bytes(data, prefix, dest, max_files=max_files):
            raise RustflowError(f"unsupported archive format for s3 key {prefix!r}")
        return dest

    clean_prefix = prefix.lstrip("/")
    dir_prefix = clean_prefix if (not clean_prefix or clean_prefix.endswith("/")) else f"{clean_prefix}/"
    token: Optional[str] = None
    seen_tokens: set[str] = set()
    file_count = 0
    total_bytes = 0
    while True:
        list_kwargs: dict[str, Any] = {"Bucket": bucket_name, "Prefix": clean_prefix}
        if token:
            list_kwargs["ContinuationToken"] = token
        resp = client.list_objects_v2(**list_kwargs)
        token = None
        if resp.get("IsTruncated"):
            token = resp.get("NextContinuationToken")
            if not isinstance(token, str) or not token or token in seen_tokens:
                raise RustflowError("s3_pull listing returned a missing or repeated continuation token")
            seen_tokens.add(token)
        for item in resp.get("Contents", []):
            key = item["Key"]
            if key.endswith("/"):
                continue
            if clean_prefix and key != clean_prefix and not key.startswith(dir_prefix):
                continue
            file_count += 1
            if file_count > max_files:
                raise RustflowError(f"s3_pull exceeds maximum file count ({max_files})")
            rel = key[len(dir_prefix) :].lstrip("/") if (clean_prefix and key.startswith(dir_prefix)) else (
                Path(key).name if (clean_prefix and key == clean_prefix) else key
            )
            if not rel:
                rel = Path(key).name
            out_path = _resolve_within(dest, rel)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            remaining = max_download_bytes - total_bytes
            with _atomic_output(out_path) as out:
                obj = client.get_object(Bucket=bucket_name, Key=key)
                with closing(obj["Body"]) as body:
                    total_bytes += _copy_download(body, out, remaining, f"s3_pull prefix {prefix!r}")
        if token is None:
            break
    return dest


def execute_pull_steps(
    steps: list[dict[str, Any]],
    *,
    base_dir: Path,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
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
            cwd = _exec_git_clone(step, root, cwd, api_url, api_key, workspace=workspace)
        elif kind == "http_archive":
            cwd = _exec_http_archive(step, root, cwd, api_url, api_key, workspace=workspace)
        elif kind == "s3_pull":
            cwd = _exec_s3_pull(
                step, root, cwd, api_url, api_key, s3_client=s3_client, workspace=workspace
            )
        elif kind == "set_working_directory":
            rel = str(step.get("directory") or "").strip()
            if not rel:
                raise RustflowError("set_working_directory requires non-empty `directory`")
            cwd = _resolve_within(cwd, rel)
            if not cwd.is_dir():
                issue = "is not a directory" if cwd.exists() else "does not exist"
                raise RustflowError(f"set_working_directory target {issue}: {rel!r}")
        else:
            raise RustflowError(f"unknown pull step kind: {kind!r}")
    return cwd
