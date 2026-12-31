"""Regression tests for rustflow Python SDK audit fixes (Commit 12)."""

from __future__ import annotations

import asyncio
import base64
import enum
import http.server
import io
import json
import logging
import os
import socket
import subprocess
import tarfile
import tempfile
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from rustflow import (
    RustflowError,
    execute_entrypoint,
    flow,
    git_clone_step,
    http_archive_step,
    load_block,
    task,
)
from rustflow import artifacts as rf_artifacts
from rustflow.decorators import _resolve_futures, _try_hydrate_cache
from rustflow.pull import _run_git, _safe_extract_tar, execute_pull_steps
from rustflow.results import LocalResultStore
from rustflow.runner import RustflowLogHandler, _coerce_value, attach_logging_bridge


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _http_json(method: str, url: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def _cli_bin() -> str:
    env_bin = os.environ.get("RUSTFLOW_CLI_BIN")
    if env_bin and Path(env_bin).exists():
        return env_bin
    repo_root = Path(__file__).resolve().parents[3]
    candidate = repo_root / "target" / "debug" / ("rustflow.exe" if os.name == "nt" else "rustflow")
    if not candidate.exists():
        pytest.fail(f"rustflow CLI binary not found at {candidate}; run `cargo build -p rustflow-cli`")
    return str(candidate)


@pytest.fixture()
def rustflow_server():
    port = _free_port()
    api_url = f"http://127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "py_audit.db"
        cfg_path = Path(tmp) / "rustflow.toml"
        escaped_db = str(db_path).replace("\\", "/")
        cfg_path.write_text(
            f"""
[server]
host = "127.0.0.1"
port = {port}

[storage]
backend = "sqlite"
path = "{escaped_db}"
max_read_connections = 4
busy_timeout_ms = 5000

[observability]
log_level = "error"
log_format = "json"
""",
            encoding="utf-8",
        )
        proc = subprocess.Popen(
            [_cli_bin(), "server", "start", "--config", str(cfg_path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            deadline = time.time() + 10.0
            while time.time() < deadline:
                try:
                    status, payload = _http_json("GET", f"{api_url}/readyz")
                    if status == 200 and payload.get("status") == "ready":
                        break
                except Exception:
                    time.sleep(0.1)
            else:
                out, err = proc.communicate(timeout=2)
                pytest.fail(f"server failed to become ready: stdout={out!r} stderr={err!r}")
            yield api_url
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


def test_git_clone_rejects_option_and_ext_injection_and_redacts_base64(tmp_path: Path) -> None:
    # Option injection in repository, branch, and commit.
    for bad_step in (
        git_clone_step(repository="--upload-pack=evil"),
        git_clone_step(repository="https://example.com/repo.git", branch="--orphan"),
        git_clone_step(repository="https://example.com/repo.git", commit="--help"),
        git_clone_step(repository="ext::sh -c echo"),
    ):
        with pytest.raises(RustflowError):
            execute_pull_steps([bad_step], base_dir=tmp_path)

    # Base64-encoded basic auth token must be redacted in git stderr error messages.
    raw_secret = "s3cr3t-token-value"
    basic = base64.b64encode(f"x-access-token:{raw_secret}".encode("utf-8")).decode("ascii")
    with pytest.raises(RustflowError) as exc_info:
        _run_git(
            ["config", "--get", f"nonexistent.{basic}.{raw_secret}"],
            cwd=tmp_path,
            env=os.environ.copy(),
            secrets=(raw_secret, basic),
        )
    assert raw_secret not in str(exc_info.value)
    assert basic not in str(exc_info.value)

    # Also verify a real git failure printing the token via `checkout` redacts both forms.
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    with pytest.raises(RustflowError) as exc_info2:
        _run_git(
            ["checkout", f"missing-{basic}-{raw_secret}"],
            cwd=tmp_path,
            env=os.environ.copy(),
            secrets=(raw_secret, basic),
        )
    msg = str(exc_info2.value)
    assert raw_secret not in msg
    assert basic not in msg
    assert "***" in msg


def test_http_archive_strips_auth_on_cross_origin_redirect_and_extracts_presigned_targz(
    tmp_path: Path,
) -> None:
    # Build a valid .tar.gz archive in memory.
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        payload = b"hello from tar"
        info = tarfile.TarInfo("pkg/hello.txt")
        info.size = len(payload)
        info.mode = 0o644
        tf.addfile(info, io.BytesIO(payload))
    tar_bytes = buf.getvalue()

    target_auth_headers: list[str | None] = []
    origin_auth_headers: list[str | None] = []

    class TargetHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            target_auth_headers.append(self.headers.get("Authorization"))
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(tar_bytes)))
            self.end_headers()
            self.wfile.write(tar_bytes)

        def log_message(self, format: str, *args: Any) -> None:
            return

    target_server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), TargetHandler)
    target_port = target_server.server_address[1]
    target_thread = threading.Thread(target=target_server.serve_forever, daemon=True)
    target_thread.start()

    secret_token = "super-secret-archive-token"

    # Spin up a tiny mock API server to serve the secret block used by credentials_block.
    class OriginHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path.startswith("/api/v1/blocks/secret-credential/archive-tok"):
                body = json.dumps({"block": {"name": "archive-tok", "data": {"value": secret_token}}}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            origin_auth_headers.append(self.headers.get("Authorization"))
            self.send_response(302)
            # Use `localhost` vs `127.0.0.1` + different port so origin strictly differs.
            self.send_header(
                "Location",
                f"http://localhost:{target_port}/bundle.tar.gz?token=presigned123",
            )
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return

    origin_server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), OriginHandler)
    origin_port = origin_server.server_address[1]
    origin_thread = threading.Thread(target=origin_server.serve_forever, daemon=True)
    origin_thread.start()

    try:
        dest = tmp_path / "extracted"
        api_url = f"http://127.0.0.1:{origin_port}"
        execute_pull_steps(
            [
                http_archive_step(
                    url=f"{api_url}/download.tar.gz?sig=abc",
                    credentials_block="archive-tok",
                    directory="extracted",
                    allow_private_network=True,
                )
            ],
            base_dir=tmp_path,
            api_url=api_url,
        )
        assert origin_auth_headers == [f"Bearer {secret_token}"]
        assert target_auth_headers == [None]
        assert (dest / "pkg" / "hello.txt").read_bytes() == b"hello from tar"
    finally:
        origin_server.shutdown()
        target_server.shutdown()
        origin_server.server_close()
        target_server.server_close()


def test_safe_extract_tar_rejects_fifo_member(tmp_path: Path) -> None:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        fifo = tarfile.TarInfo("evil.fifo")
        fifo.type = tarfile.FIFOTYPE
        tf.addfile(fifo)
    with pytest.raises(RustflowError, match="special file"):
        _safe_extract_tar(buf.getvalue(), tmp_path / "out")


def test_local_result_store_rejects_escape_and_roundtrips_percent_and_space(tmp_path: Path) -> None:
    store_dir = tmp_path / "store with spaces %25"
    store = LocalResultStore(store_dir)
    outside = tmp_path / "outside.json"
    outside.write_text(json.dumps({"format": "json", "value": "secret"}), encoding="utf-8")

    # Roundtrip with spaces and literal `%25` in the store path (must not double-decode).
    uri = store.put("item-1", {"ok": True, "n": 42})
    assert store.get(uri) == {"ok": True, "n": 42}

    # Escaping store root_dir must be rejected.
    with pytest.raises(RustflowError, match="escapes root_dir"):
        store.get(outside.as_uri())

    # Non-local authority must be rejected.
    with pytest.raises(RustflowError):
        store.get("file://evil.example/etc/passwd")

    # _try_hydrate_cache must NOT read arbitrary file:// URIs when no store is configured.
    cached = _try_hydrate_cache(outside.as_uri(), store=None)
    assert getattr(cached, "data_ref", None) == outside.as_uri()


def test_attach_logging_bridge_refcounted_across_concurrent_threads() -> None:
    root = logging.getLogger()
    entered_both = threading.Barrier(2)
    release_first = threading.Event()
    first_exited = threading.Event()
    errors: list[BaseException] = []

    def count_handlers() -> int:
        return sum(1 for h in root.handlers if isinstance(h, RustflowLogHandler))

    def worker_a() -> None:
        try:
            with attach_logging_bridge():
                entered_both.wait(timeout=5)
                assert count_handlers() == 1
                release_first.wait(timeout=5)
            first_exited.set()
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    def worker_b() -> None:
        try:
            with attach_logging_bridge():
                entered_both.wait(timeout=5)
                assert count_handlers() == 1
                release_first.set()
                assert first_exited.wait(timeout=5)
                # Must remain attached while worker_b is still inside its `with` block.
                assert count_handlers() == 1
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    t1 = threading.Thread(target=worker_a)
    t2 = threading.Thread(target=worker_b)
    t1.start()
    t2.start()
    t1.join(timeout=5)
    t2.join(timeout=5)
    assert not errors, errors
    assert count_handlers() == 0


class _Color(enum.Enum):
    RED = "red"
    BLUE = "blue"


def test_coerce_value_handles_pep604_union_enum_none() -> None:
    assert _coerce_value("red", _Color | None) is _Color.RED
    assert _coerce_value(None, _Color | None) is None


def test_task_cancelled_and_keyboard_interrupt_do_not_retry(rustflow_server: str) -> None:
    sync_calls = {"n": 0}
    async_calls = {"n": 0}

    @task(name="kb-no-retry", retries=3, retry_delay_seconds=0.01)
    def kb_task() -> None:
        sync_calls["n"] += 1
        raise KeyboardInterrupt("stop now")

    @flow(name="kb-flow", namespace="audit", api_url=rustflow_server)
    def kb_flow() -> None:
        kb_task()

    with pytest.raises(KeyboardInterrupt):
        kb_flow()
    assert sync_calls["n"] == 1

    @task(name="async-cancel-no-retry", retries=3, retry_delay_seconds=0.01)
    async def async_cancel_task() -> None:
        async_calls["n"] += 1
        raise asyncio.CancelledError("cancelled")

    @flow(name="async-cancel-flow", namespace="audit", api_url=rustflow_server)
    async def async_cancel_flow() -> None:
        await async_cancel_task()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(async_cancel_flow())
    assert async_calls["n"] == 1


def test_resolve_futures_supports_set_and_wait_for_set(rustflow_server: str) -> None:
    from concurrent.futures import Future
    from rustflow.context import TaskFuture

    f_raw1: Future[int] = Future()
    f_raw1.set_result(1)
    f_raw2: Future[int] = Future()
    f_raw2.set_result(2)
    resolved = _resolve_futures({TaskFuture(f_raw1, None), TaskFuture(f_raw2, None)})
    assert sorted(resolved) == [1, 2]

    order: list[str] = []

    @task(name="prep-a")
    def prep_a() -> str:
        time.sleep(0.05)
        order.append("a")
        return "a"

    @task(name="prep-b")
    def prep_b() -> str:
        time.sleep(0.05)
        order.append("b")
        return "b"

    @task(name="final-after-set")
    def final_after_set() -> str:
        order.append("final")
        return "ok"

    @flow(name="wait-for-set-flow", namespace="audit", api_url=rustflow_server)
    def wait_for_set_flow() -> str:
        f1 = prep_a.submit()
        f2 = prep_b.submit()
        return final_after_set.submit(wait_for={f1, f2}).result()

    assert wait_for_set_flow() == "ok"
    assert order[-1] == "final"
    assert set(order[:2]) == {"a", "b"}


def test_blank_flow_run_id_env_starts_fresh_run(
    rustflow_server: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RUSTFLOW_FLOW_RUN_ID", "")

    @flow(name="blank-env-flow", namespace="audit", api_url=rustflow_server)
    def blank_env_flow() -> str:
        return "fresh"

    assert blank_env_flow() == "fresh"


def test_blocks_and_artifacts_http_404_raise_rustflow_error(rustflow_server: str) -> None:
    with pytest.raises(RustflowError, match="HTTP 404"):
        load_block("secret-credential", "does-not-exist", api_url=rustflow_server)
    with pytest.raises(RustflowError, match="HTTP 404"):
        rf_artifacts._http_json(
            "GET",
            f"{rustflow_server}/api/v1/artifacts/00000000-0000-0000-0000-000000000000",
            None,
        )


def test_unawaited_submit_completes_before_flow_and_cancelled_attach_rejected(
    rustflow_server: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    done_flag = threading.Event()

    @task(name="slow-submitted")
    def slow_submitted() -> str:
        time.sleep(0.25)
        done_flag.set()
        return "finished"

    @flow(name="unawaited-submit-flow", namespace="audit", api_url=rustflow_server)
    def unawaited_submit_flow() -> str:
        slow_submitted.submit()
        return "returned-early"

    assert unawaited_submit_flow() == "returned-early"
    assert done_flag.is_set()

    _, runs_resp = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs?limit=20")
    run_row = next(r for r in runs_resp["flow_runs"] if r["name"] == "unawaited-submit-flow-run")
    _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_row['id']}")
    assert detail["flow_run"]["state_type"] == "completed"
    assert len(detail["task_runs"]) == 1
    assert detail["task_runs"][0]["state_type"] == "completed"

    # Create and immediately cancel a flow run via deployment trigger, then try attaching to it.
    _, flows_resp = _http_json("GET", f"{rustflow_server}/api/v1/flows")
    flow_id = flows_resp["flows"][0]["id"]
    _, dep_resp = _http_json(
        "POST",
        f"{rustflow_server}/api/v1/deployments",
        {"flow_id": flow_id, "name": "cancel-attach-dep"},
    )
    dep_id = dep_resp["deployment"]["id"]
    _, created = _http_json(
        "POST",
        f"{rustflow_server}/api/v1/deployments/{dep_id}/run",
        {"name": "already-cancelled-attach"},
    )
    cancelled_id = created["flow_run"]["id"]
    _http_json("POST", f"{rustflow_server}/api/v1/flow-runs/{cancelled_id}/cancel", {"reason": "test"})

    executed = {"ran": False}

    @flow(name="attach-cancelled-flow", namespace="audit", api_url=rustflow_server)
    def attach_cancelled_flow() -> str:
        executed["ran"] = True
        return "should-not-run"

    monkeypatch.setenv("RUSTFLOW_FLOW_RUN_ID", cancelled_id)
    with pytest.raises(RustflowError):
        attach_cancelled_flow()
    assert executed["ran"] is False


def test_task_cancel_passes_json_object_and_not_none(rustflow_server: str) -> None:
    # Verifies @task cancel handler does not fail with TypeError when proposing cancelled state.
    seen_details: list[Any] = []
    from rustflow.context import _current_flow, FlowRunContext

    class _FakeSession:
        flow_run_id = "00000000-0000-0000-0000-000000000001"

        def is_cancelled(self) -> bool:
            return False

        def create_task_run(self, **_: Any) -> tuple[str, int]:
            return ("00000000-0000-0000-0000-000000000002", 1)

        def propose_task_state(
            self,
            task_run_id: str,
            expected_version: int,
            state_type: str,
            message: str | None = None,
            data_ref: str | None = None,
            details_json: str = "{}",
        ) -> str:
            if not isinstance(details_json, str):
                raise TypeError(f"details_json must be str, got {type(details_json)}")
            seen_details.append((state_type, details_json))
            return json.dumps({"decision": {"decision": "accept", "state": {"details": {}}}, "new_version": expected_version + 1})

    @task(name="cancel-details-task")
    def cancel_sync() -> None:
        raise KeyboardInterrupt("stop")

    @task(name="cancel-details-async-task")
    async def cancel_async() -> None:
        raise asyncio.CancelledError("stop-async")

    tok = _current_flow.set(FlowRunContext(session=_FakeSession(), flow_run_id="00000000-0000-0000-0000-000000000001", api_url=rustflow_server))
    try:
        with pytest.raises(KeyboardInterrupt):
            cancel_sync()
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(cancel_async())
    finally:
        _current_flow.reset(tok)

    cancelled_calls = [d for st, d in seen_details if st == "cancelled"]
    assert cancelled_calls == ["{}", "{}"]


def test_register_deployment_preserves_existing_work_queue_settings(rustflow_server: str) -> None:
    from rustflow.decorators import _register_deployment

    _, pool_resp = _http_json(
        "POST",
        f"{rustflow_server}/api/v1/work-pools",
        {"name": "preserve-q-pool", "pool_type": "process", "base_job_template": {}, "paused": False},
    )
    pool_id = pool_resp["work_pool"]["id"]
    _, q_resp = _http_json(
        "POST",
        f"{rustflow_server}/api/v1/work-pools/{pool_id}/queues",
        {"name": "critical", "priority": 7, "concurrency_limit": 3, "paused": True},
    )
    orig_q_id = q_resp["work_queue"]["id"]

    dep, _, q_id = _register_deployment(
        endpoint=rustflow_server,
        token=None,
        namespace="audit",
        flow_name="preserve-q-flow",
        deployment_name="d1",
        param_schema={},
        cron=None,
        interval=None,
        rrule=None,
        schedules=None,
        timezone_name="UTC",
        parameters={},
        work_pool="preserve-q-pool",
        work_pool_type="process",
        image=None,
        work_queue="critical",
        concurrency_limit=None,
        collision_strategy="enqueue",
        entrypoint="flow.py:fn",
        working_dir=None,
        paused=False,
    )
    assert dep["work_queue_id"] == orig_q_id
    assert q_id == orig_q_id

    _, queues_after = _http_json("GET", f"{rustflow_server}/api/v1/work-pools/{pool_id}/queues")
    q_after = next(q for q in queues_after["work_queues"] if q["id"] == orig_q_id)
    assert q_after["priority"] == 7
    assert q_after["concurrency_limit"] == 3
    assert q_after["paused"] is True


def test_execute_entrypoint_chdir_inside_pulled_dir_and_restores_cwd(
    rustflow_server: str, tmp_path: Path
) -> None:
    archive_buf = io.BytesIO()
    with tarfile.open(fileobj=archive_buf, mode="w:gz") as tf:
        data_bytes = b"hello-from-relative-cwd"
        data_info = tarfile.TarInfo("data.txt")
        data_info.size = len(data_bytes)
        tf.addfile(data_info, io.BytesIO(data_bytes))

        py_src = (
            "from pathlib import Path\n"
            "from rustflow import flow\n"
            "@flow(name='chdir-flow', namespace='audit')\n"
            "def main() -> str:\n"
            "    return Path('data.txt').read_text(encoding='utf-8')\n"
        ).encode("utf-8")
        py_info = tarfile.TarInfo("job.py")
        py_info.size = len(py_src)
        tf.addfile(py_info, io.BytesIO(py_src))
    tar_bytes = archive_buf.getvalue()

    class _ArchiveHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "application/gzip")
            self.send_header("Content-Length", str(len(tar_bytes)))
            self.end_headers()
            self.wfile.write(tar_bytes)

        def log_message(self, format: str, *args: Any) -> None:
            return

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _ArchiveHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    before_cwd = os.getcwd()
    try:
        res = execute_entrypoint(
            "job.py:main",
            pull_steps=[
                http_archive_step(
                    f"http://127.0.0.1:{port}/bundle.tar.gz",
                    allow_private_network=True,
                )
            ],
            api_url=rustflow_server,
        )
        assert res == "hello-from-relative-cwd"
        assert os.getcwd() == before_cwd
    finally:
        srv.shutdown()
        srv.server_close()


def test_s3_pull_enforces_prefix_directory_boundary(tmp_path: Path) -> None:
    objects = {
        "app/main.py": b"print('ok')",
        "app-v2/evil.py": b"print('wrong')",
        "app_other/skip.py": b"print('skip')",
    }

    class _FakeS3:
        def list_objects_v2(self, Bucket: str, Prefix: str, **_: Any) -> dict[str, Any]:
            return {
                "Contents": [{"Key": k} for k in objects if k.startswith(Prefix)],
                "IsTruncated": False,
            }

        def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
            return {"Body": io.BytesIO(objects[Key])}

    dest = tmp_path / "s3_out"
    execute_pull_steps(
        [{"kind": "s3_pull", "bucket": "b", "prefix": "app", "directory": "s3_out"}],
        base_dir=tmp_path,
        s3_client=_FakeS3(),
    )
    assert (dest / "main.py").exists()
    assert not (dest / "evil.py").exists()
    assert not (dest / "skip.py").exists()
    assert not (dest / "-v2" / "evil.py").exists()


def test_workspace_header_forwarded_across_python_http_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    from rustflow import blocks as rf_blocks
    from rustflow import variables as rf_vars

    seen_headers: list[tuple[str, str | None]] = []

    class _HeaderHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            seen_headers.append((self.path, self.headers.get("X-Rustflow-Workspace")))
            if self.path.startswith("/api/v1/variables/"):
                payload = {"variable": {"key": "k", "value": "v"}}
            elif self.path.startswith("/api/v1/block-types"):
                payload = {"block_types": []}
            else:
                payload = {"artifacts": []}
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, format: str, *args: Any) -> None:
            return

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _HeaderHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{port}"
        monkeypatch.setenv("RUSTFLOW_WORKSPACE", "team-ws")
        assert rf_vars.get_variable("k", api_url=base) == "v"
        assert rf_blocks.list_block_types(api_url=base) == []
        assert rf_artifacts.list_artifacts(api_url=base) == []
        assert all(ws == "team-ws" for _, ws in seen_headers)
        assert len(seen_headers) == 3
    finally:
        srv.shutdown()
        srv.server_close()


def test_flow_serve_sends_offline_heartbeat_on_exit(rustflow_server: str) -> None:
    @flow(name="serve-hb-flow", namespace="audit", api_url=rustflow_server)
    def serve_hb_flow() -> str:
        return "ok"

    stop_ev = threading.Event()
    stopper = threading.Timer(0.25, stop_ev.set)
    stopper.start()
    try:
        count = serve_hb_flow.serve(
            "serve-hb-dep",
            work_pool="serve-hb-pool",
            worker_name="serve-hb-worker",
            poll_interval=0.05,
            stop_event=stop_ev,
        )
    finally:
        stopper.cancel()

    assert count == 0
    _, pools_resp = _http_json("GET", f"{rustflow_server}/api/v1/work-pools?limit=50")
    pool_id = next(p["id"] for p in pools_resp["work_pools"] if p["name"] == "serve-hb-pool")
    _, workers_resp = _http_json("GET", f"{rustflow_server}/api/v1/work-pools/{pool_id}/workers")
    w = next(w for w in workers_resp["workers"] if w["name"] == "serve-hb-worker")
    assert w["status"] == "offline"


def test_http_archive_blocks_private_ips_by_default_and_enforces_caps(tmp_path: Path) -> None:
    import zipfile

    for blocked in (
        "http://127.0.0.1:4200/a.zip",
        "http://169.254.169.254/latest/meta-data/a.zip",
        "http://[64:ff9b::169.254.169.254]/a.zip",
    ):
        with pytest.raises(RustflowError, match="SSRF policy"):
            execute_pull_steps([http_archive_step(blocked)], base_dir=tmp_path)

    # Same-origin redirect must preserve Authorization header while download cap rejects oversized body.
    seen_auth: list[str | None] = []
    zbuf = io.BytesIO()
    with zipfile.ZipFile(zbuf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("big.txt", b"A" * 4096)
    zip_bytes = zbuf.getvalue()

    class SameOriginHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path.startswith("/api/v1/blocks/secret-credential/same-tok"):
                body = json.dumps({"block": {"name": "same-tok", "data": {"value": "tok-123"}}}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            seen_auth.append(self.headers.get("Authorization"))
            if self.path == "/redir.zip":
                self.send_response(302)
                self.send_header("Location", "/final.zip")
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/zip")
            self.send_header("Content-Length", str(len(zip_bytes)))
            self.end_headers()
            self.wfile.write(zip_bytes)

        def log_message(self, format: str, *args: Any) -> None:
            return

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), SameOriginHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{port}"
        execute_pull_steps(
            [
                http_archive_step(
                    f"{base}/redir.zip",
                    credentials_block="same-tok",
                    directory="same-out",
                    allow_private_network=True,
                )
            ],
            base_dir=tmp_path,
            api_url=base,
        )
        assert seen_auth == ["Bearer tok-123", "Bearer tok-123"]
        assert (tmp_path / "same-out" / "big.txt").read_bytes() == b"A" * 4096

        with pytest.raises(RustflowError, match="maximum size"):
            execute_pull_steps(
                [
                    http_archive_step(
                        f"{base}/final.zip",
                        allow_private_network=True,
                        max_bytes=16,
                    )
                ],
                base_dir=tmp_path,
            )
    finally:
        srv.shutdown()
        srv.server_close()

    # Zip-bomb guard must enforce actual decompressed byte budget.
    from rustflow.pull import _safe_extract_zip

    with pytest.raises(RustflowError, match="maximum extracted size"):
        _safe_extract_zip(zip_bytes, tmp_path / "bomb", max_extracted_bytes=100)


def test_workspace_override_propagates_and_submit_diamond_no_deadlock(
    rustflow_server: str,
) -> None:
    import asyncio
    import time

    from rustflow.context import _attach_flow_override, get_flow_context

    seen_ws: list[Optional[str]] = []

    @flow(name="ws-override-flow", namespace="audit", api_url=rustflow_server)
    def ws_override_flow() -> Optional[str]:
        ws = get_flow_context().workspace
        seen_ws.append(ws)
        return ws

    tok = _attach_flow_override.set((None, rustflow_server, None, "{}", "override-ws"))
    try:
        assert ws_override_flow() == "override-ws"
    finally:
        _attach_flow_override.reset(tok)
    assert seen_ws == ["override-ws"]

    # Async flow + concurrent async tasks must not block event loop.
    @task(name="async-sleep-task")
    async def async_sleep_task(val: int) -> int:
        await asyncio.sleep(0.05)
        return val * 2

    @flow(name="async-gather-flow", namespace="audit", api_url=rustflow_server)
    async def async_gather_flow() -> list[int]:
        return list(await asyncio.gather(async_sleep_task(1), async_sleep_task(2), async_sleep_task(3)))

    assert asyncio.run(async_gather_flow()) == [2, 4, 6]

    # Submit >= max_workers dependent tasks in a diamond/chain without deadlocking thread pool.
    @task(name="add-one")
    def add_one(x: int) -> int:
        time.sleep(0.02)
        return x + 1

    @task(name="join-two")
    def join_two(a: int, b: int) -> int:
        return a + b

    @flow(name="diamond-submit-flow", namespace="audit", api_url=rustflow_server, max_workers=2)
    def diamond_submit_flow() -> int:
        f1 = add_one.submit(0)
        f2 = add_one.submit(f1)
        f3 = add_one.submit(f2)
        f4 = add_one.submit(f3)
        f5 = add_one.submit(f1)
        f6 = add_one.submit(f5)
        final = join_two.submit(f4, f6)
        return int(final.result(timeout=15))

    assert diamond_submit_flow() == 7


def test_batch_b_task_flow_cancelled_store_failure_proxy_redaction_and_tar_cap(
    rustflow_server: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from rustflow.context import FlowRunContext, _current_flow
    from rustflow.exceptions import FlowCancelledError
    from rustflow.pull import _exec_git_clone, _exec_http_archive, _safe_extract_tar

    # 1. FlowCancelledError inside @task with retries>0 must NOT retry and must propose cancelled.
    states: list[tuple[str, str | None]] = []

    class _FakeSession:
        flow_run_id = "00000000-0000-0000-0000-000000000011"

        def is_cancelled(self) -> bool:
            return False

        def create_task_run(self, **_: Any) -> tuple[str, int]:
            return ("00000000-0000-0000-0000-000000000012", 1)

        def propose_task_state(
            self,
            task_run_id: str,
            expected_version: int,
            state_type: str,
            message: str | None = None,
            data_ref: str | None = None,
            details_json: str = "{}",
        ) -> str:
            states.append((state_type, message))
            return json.dumps(
                {
                    "decision": {"decision": "accept", "state": {"details": {}}},
                    "new_version": expected_version + 1,
                }
            )

    attempts = {"sync": 0, "async": 0}

    @task(name="fc-sync", retries=3)
    def fc_sync() -> None:
        attempts["sync"] += 1
        raise FlowCancelledError("cancelled inside sync task")

    @task(name="fc-async", retries=3)
    async def fc_async() -> None:
        attempts["async"] += 1
        raise FlowCancelledError("cancelled inside async task")

    tok = _current_flow.set(
        FlowRunContext(
            session=_FakeSession(),
            flow_run_id="00000000-0000-0000-0000-000000000011",
            api_url=rustflow_server,
        )
    )
    try:
        with pytest.raises(FlowCancelledError):
            fc_sync()
        with pytest.raises(FlowCancelledError):
            asyncio.run(fc_async())
    finally:
        _current_flow.reset(tok)
    assert attempts == {"sync": 1, "async": 1}
    assert [s for s, _ in states if s == "cancelled"] == ["cancelled", "cancelled"]
    assert all(s != "failed" for s, _ in states)

    # 2. store.put() failure inside @task must mark task failed instead of leaving it Running.
    put_states: list[str] = []

    class _FailStore:
        def put(self, key: str, value: Any) -> str:
            raise OSError("disk full")

        def get(self, uri: str) -> Any:
            return None

    class _FakeSession2(_FakeSession):
        def propose_task_state(
            self,
            task_run_id: str,
            expected_version: int,
            state_type: str,
            message: str | None = None,
            data_ref: str | None = None,
            details_json: str = "{}",
        ) -> str:
            put_states.append(state_type)
            return json.dumps(
                {
                    "decision": {"decision": "accept", "state": {"details": {}}},
                    "new_version": expected_version + 1,
                }
            )

    @task(name="fail-store-task", persist_result=True, result_store=_FailStore())
    def fail_store_task() -> dict[str, int]:
        return {"ok": 1}

    tok2 = _current_flow.set(
        FlowRunContext(
            session=_FakeSession2(),
            flow_run_id="00000000-0000-0000-0000-000000000011",
            api_url=rustflow_server,
        )
    )
    try:
        with pytest.raises(OSError, match="disk full"):
            fail_store_task()
    finally:
        _current_flow.reset(tok2)
    assert put_states[-1] == "failed"

    # 3. asyncio.CancelledError in async @flow marks flow run cancelled (not failed).
    @flow(name="async-cancel-flow", namespace="audit", api_url=rustflow_server)
    async def async_cancel_flow() -> None:
        raise asyncio.CancelledError("caller cancelled")

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(async_cancel_flow())
    _, runs_resp = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs?limit=50")
    cancelled_run = next(
        r for r in runs_resp["flow_runs"] if r["name"].startswith("async-cancel-flow")
    )
    assert cancelled_run["state_type"] == "cancelled"

    # 4. http_archive ignores HTTP_PROXY when allow_private_network=False (blocks private host directly).
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.delenv("RUSTFLOW_ALLOW_PRIVATE_PULL", raising=False)
    with pytest.raises(RustflowError, match="SSRF policy"):
        _exec_http_archive(
            {"url": "http://127.0.0.1:12345/archive.tar.gz"},
            tmp_path,
            tmp_path,
            rustflow_server,
            None,
        )

    # 5. git_clone redacts inline password from repository URL in stderr.
    def _fake_git_fail(*args: Any, **kwargs: Any) -> Any:
        import subprocess as _sp

        return _sp.CompletedProcess(
            args=args[0],
            returncode=128,
            stdout="",
            stderr="fatal: auth failed for https://user:inline-s3cr3t%21@example.com/org/repo.git",
        )

    monkeypatch.setattr("rustflow.pull.subprocess.run", _fake_git_fail)
    with pytest.raises(RustflowError) as exc_info:
        _exec_git_clone(
            {"repository": "https://user:inline-s3cr3t%21@example.com/org/repo.git"},
            tmp_path,
            tmp_path,
            rustflow_server,
            None,
        )
    assert "inline-s3cr3t" not in str(exc_info.value)

    # 6. _safe_extract_tar enforces incremental max_files cap.
    tar_buf = io.BytesIO()
    with tarfile.open(fileobj=tar_buf, mode="w:gz") as tf:
        for i in range(5):
            info = tarfile.TarInfo(f"f{i}.txt")
            info.size = 1
            tf.addfile(info, io.BytesIO(b"x"))
    with pytest.raises(RustflowError, match="maximum file count"):
        _safe_extract_tar(tar_buf.getvalue(), tmp_path / "tar_out", max_files=3)
