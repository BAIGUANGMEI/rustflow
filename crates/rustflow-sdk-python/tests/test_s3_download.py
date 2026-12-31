"""Exercise boto3's actual S3 paging and streaming against an isolated loopback fixture."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import threading
from urllib.parse import parse_qs, urlsplit

import pytest

from rustflow import AwsCredentials, RustflowError, S3Bucket, execute_pull_steps, flow, s3_pull_step


def test_s3_bucket_and_credentials_blocks_drive_the_download(rustflow_server: str, tmp_path: Path, monkeypatch):
    boto3 = pytest.importorskip("boto3")
    for key in list(os.environ):
        if key.startswith("AWS_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "no-config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-credentials"))
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setattr(boto3, "DEFAULT_SESSION", None)

    pages = []
    downloads = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urlsplit(self.path)
            query = parse_qs(parsed.query)
            if parsed.path.rstrip("/") == "/assets" and query.get("list-type") == ["2"]:
                cursor = query.get("continuation-token", [""])[0]
                pages.append((query.get("prefix"), cursor))
                if cursor == "":
                    body = (
                        "<IsTruncated>true</IsTruncated>"
                        "<NextContinuationToken>page+/=</NextContinuationToken>"
                        "<Contents><Key>jobs/main.py</Key><Size>3</Size></Contents>"
                    )
                elif cursor == "page+/=":
                    body = (
                        "<IsTruncated>false</IsTruncated>"
                        "<Contents><Key>jobs/lib.py</Key><Size>2</Size></Contents>"
                    )
                else:
                    self.send_error(400)
                    return
                data = (
                    '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f"{body}</ListBucketResult>"
                ).encode()
            elif parsed.path in ("/assets/jobs/main.py", "/assets/jobs/lib.py"):
                downloads.append(parsed.path)
                data = b"abc" if parsed.path.endswith("main.py") else b"de"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        endpoint = f"http://127.0.0.1:{server.server_port}"
        S3Bucket("team/input", {
            "bucket": "assets", "prefix": "jobs", "endpoint_url": endpoint, "region": "us-east-1",
        }).save(api_url=rustflow_server)
        AwsCredentials("team/reader", {
            "access_key_id": "test-only", "secret_access_key": "test-only-secret", "region": "us-east-1",
        }).save(api_url=rustflow_server)
        make_client = boto3.client
        closed = []

        def local_client(service, **options):
            # Check the destination before constructing a client, even if block lookup regresses.
            assert service == "s3" and options["endpoint_url"] == endpoint
            assert options["aws_access_key_id"] == "test-only"
            assert options["aws_secret_access_key"] == "test-only-secret"
            client = make_client(service, **options)
            close = client.close

            def close_client():
                close()
                closed.append(client)

            monkeypatch.setattr(client, "close", close_client)
            return client

        monkeypatch.setattr(boto3, "client", local_client)

        @flow(api_url=rustflow_server)
        def job():
            pass

        step = s3_pull_step(
            s3_bucket_block="team/input", credentials_block="team/reader",
            directory="src", max_files=2, max_bytes=5,
        )
        dep = job.deploy("assets", work_pool="test", entrypoint="main.py:job", pull_steps=[step], paused=True)
        steps = dep["pull_steps"]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            source = execute_pull_steps(steps, base_dir=tmp_path, api_url=rustflow_server)
            assert source == tmp_path / "src"
            assert (source / "main.py").read_bytes() == b"abc"
            assert (source / "lib.py").read_bytes() == b"de"
            assert pages == [(["jobs"], ""), (["jobs"], "page+/=")]
            assert downloads == ["/assets/jobs/main.py", "/assets/jobs/lib.py"]
            steps[0]["max_files"] = 1
            with pytest.raises(RustflowError, match="maximum file count"):
                execute_pull_steps(steps, base_dir=tmp_path / "over", api_url=rustflow_server)
            assert downloads[2:] == ["/assets/jobs/main.py"]
            assert len(closed) == 2 and closed[0] is not closed[1]
        finally:
            server.shutdown()
            thread.join(timeout=5)
