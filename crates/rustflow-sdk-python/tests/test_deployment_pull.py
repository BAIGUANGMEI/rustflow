"""Deployment pull steps across the SDK, HTTP API, storage and process worker."""

import http.server
import io
from pathlib import Path
import sys
import threading
import urllib.error
import zipfile

import pytest

from rustflow import flow, http_archive_step
from rustflow_test_support import http_json, process_worker, wait_for_completion


def test_deployment_round_trips_download_limits(rustflow_server: str) -> None:
    @flow(api_url=rustflow_server)
    def task():
        pass

    steps = [
        {"kind": "http_archive", "url": "https://example.org/code.zip", "max_bytes": 123, "max_files": 2},
        {"kind": "s3_pull", "bucket": "assets", "prefix": "jobs/", "max_bytes": 456, "max_files": 3},
    ]
    saved = task.deploy(
        "limited", work_pool="jobs", entrypoint="run.py:task", pull_steps=steps, paused=True
    )
    path = f"{rustflow_server}/api/v1/deployments"
    _, fetched = http_json("GET", path)
    assert fetched["deployments"] == [saved]
    for sent, stored in zip(steps, saved["pull_steps"], strict=True):
        assert sent.items() <= stored.items()

    for step in steps:
        for key, value in [("max_bytes", 0), ("max_files", 10001), ("max_bytes", 104857601)]:
            with pytest.raises(urllib.error.HTTPError) as error:
                http_json("POST", path, {**saved, "pull_steps": [{**step, key: value}]})
            assert error.value.code == 400
    assert http_json("GET", path)[1]["deployments"] == [saved]


def test_process_worker_applies_pull_limits_before_import(rustflow_server: str, tmp_path: Path) -> None:
    api = f"{rustflow_server}/api/v1"
    http_json("POST", f"{api}/work-pools", {
        "name": "pull", "pool_type": "process",
        "base_job_template": {
            "command": [sys.executable, "-m", "rustflow", "execute"],
            "env": {"RUSTFLOW_ALLOW_PRIVATE_PULL": "1", "NO_PROXY": "127.0.0.1"},
        },
    })
    marker = tmp_path / "imported"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        archive.writestr("run.py", (
            "from pathlib import Path\nfrom rustflow import flow\n"
            f"Path({str(marker)!r}).touch()\n"
            "@flow(name='download')\ndef job():\n    pass\n"
        ))
        archive.writestr("config.txt", "settings")
    data = buf.getvalue()

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    @flow(api_url=rustflow_server, name="download")
    def job():
        pass

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        url = f"http://127.0.0.1:{server.server_port}/code.zip"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with process_worker(rustflow_server, "pull", tmp_path) as worker:
                for max_bytes, max_files, error in [
                    (len(data) - 1, 2, "maximum size"),
                    (len(data), 1, "maximum file count"),
                    (len(data), 2, None),
                ]:
                    dep = job.deploy(
                        "download", work_pool="pull", entrypoint="run.py:job",
                        pull_steps=[http_archive_step(url, max_bytes=max_bytes, max_files=max_files)],
                    )
                    _, created = http_json("POST", f"{api}/deployments/{dep['id']}/run", {})
                    run_id = created["flow_run"]["id"]
                    wait_for_completion(
                        rustflow_server, run_id, worker, expected_state="crashed" if error else "completed"
                    )
                    if error:
                        assert not marker.exists()
                        _, logs = http_json("GET", f"{api}/flow-runs/{run_id}/logs")
                        assert any(error in line["message"] for line in logs["logs"]), logs
                    else:
                        assert marker.exists()
        finally:
            server.shutdown()
            thread.join(timeout=5)


def test_invalid_pull_sources_do_not_overwrite_a_deployment(rustflow_server: str) -> None:
    @flow(api_url=rustflow_server)
    def task():
        pass

    saved = task.deploy("source", work_pool="jobs", entrypoint="run.py:task", paused=True)
    path = f"{rustflow_server}/api/v1/deployments"
    for step in [
        {"kind": "git_clone", "repository": "  "},
        {"kind": "s3_pull", "s3_bucket_block": "  "},
        {"kind": "s3_pull", "bucket": " "},
        {"kind": "set_working_directory", "directory": " "},
        {"kind": "http_archive", "url": "https:///path"},
        {"kind": "http_archive", "url": "file:///job.zip"},
        {"kind": "http_archive", "url": "https://bad host/code.zip"},
    ]:
        with pytest.raises(urllib.error.HTTPError) as error:
            http_json("POST", path, {**saved, "pull_steps": [step]})
        assert error.value.code == 400
        assert b"pull_steps[0]" in error.value.read()
    assert http_json("GET", path)[1]["deployments"] == [saved]
