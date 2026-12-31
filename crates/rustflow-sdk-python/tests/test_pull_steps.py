"""Regression coverage for the deployment source retrieval steps."""

import io
from pathlib import Path
import tarfile
from typing import Any
import urllib.request
import zipfile

import pytest

from rustflow import execute_pull_steps, http_archive_step, s3_pull_step
from rustflow.exceptions import RustflowError
from rustflow.pull import MAX_ARCHIVE_DOWNLOAD_BYTES, MAX_ARCHIVE_FILES


def _zip(**files: bytes) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as archive:
        for name, data in files.items():
            archive.writestr(name, data)
    return buf.getvalue()


class S3:
    """Keep strong references so garbage collection cannot mask unclosed bodies."""

    def __init__(self, objects: dict[str, bytes]) -> None:
        self.objects = objects
        self.bodies: list[io.BytesIO] = []

    def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
        return {"Contents": [{"Key": key} for key in self.objects]}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, io.BytesIO]:
        body = io.BytesIO(self.objects[Key])
        self.bodies.append(body)
        return {"Body": body}


@pytest.mark.parametrize("archive", [False, True])
@pytest.mark.parametrize("over_limit", [False, True])
def test_s3_closes_body_on_success_and_limit_error(
    tmp_path: Path, archive: bool, over_limit: bool
) -> None:
    prefix = "app.zip" if archive else "app"
    data = _zip(job=b"run") if archive else b"run"
    s3 = S3({prefix if archive else "app/job": data})
    step = s3_pull_step(bucket="bucket", prefix=prefix)
    step["max_bytes"] = len(data) - int(over_limit)
    if over_limit:
        with pytest.raises(RustflowError, match="maximum size"):
            execute_pull_steps([step], base_dir=tmp_path, s3_client=s3)
        assert not (tmp_path / "job").exists()
    else:
        execute_pull_steps([step], base_dir=tmp_path, s3_client=s3)
        assert (tmp_path / "job").read_bytes() == b"run"
    assert len(s3.bodies) == 1 and s3.bodies[0].closed


def test_s3_closes_body_on_read_failure(tmp_path: Path) -> None:
    class BrokenBody(io.BytesIO):
        def read(self, n: int = -1) -> bytes:
            raise OSError("interrupted")

    class BrokenS3(S3):
        def get_object(self, **kwargs: Any) -> dict[str, io.BytesIO]:
            self.bodies.append(BrokenBody())
            return {"Body": self.bodies[0]}

    s3 = BrokenS3({"app/job": b""})
    with pytest.raises(OSError, match="interrupted"):
        execute_pull_steps([s3_pull_step(bucket="b", prefix="app")], base_dir=tmp_path, s3_client=s3)
    assert s3.bodies[0].closed


@pytest.mark.parametrize("tokens", [[None], [""], [5], ["a", "a"], ["a", "b", "a"]])
def test_truncated_s3_pages_must_make_progress(tmp_path: Path, tokens: list[Any]) -> None:
    class BadListing:
        def __init__(self) -> None:
            self.calls = 0

        def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
            assert self.calls < len(tokens), "retried a page with an unusable token"
            token = tokens[self.calls]
            self.calls += 1
            page: dict[str, Any] = {"IsTruncated": True}
            if token is not None:
                page["NextContinuationToken"] = token
            return page

    client = BadListing()
    with pytest.raises(RustflowError, match="continuation token"):
        execute_pull_steps([s3_pull_step(bucket="b")], base_dir=tmp_path, s3_client=client)
    assert client.calls == len(tokens)


def test_s3_budget_spans_pages_and_skips_unrelated_prefixes(tmp_path: Path) -> None:
    class Paged(S3):
        def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
            assert kwargs["Prefix"] == "src"
            if "ContinuationToken" not in kwargs:
                return {
                    "Contents": [{"Key": "src/a"}, {"Key": "src2/b"}, {"Key": "src/empty/"}],
                    "IsTruncated": True,
                    "NextContinuationToken": "opaque+/=",
                }
            assert kwargs["ContinuationToken"] == "opaque+/="
            return {"Contents": [{"Key": "src/b"}]}

    step = s3_pull_step(bucket="b", prefix="src")
    step["max_bytes"] = 4
    client = Paged({"src/a": b"abc", "src/b": b"d"})
    execute_pull_steps([step], base_dir=tmp_path / "ok", s3_client=client)
    assert (tmp_path / "ok/b").read_bytes() == b"d"
    step["max_bytes"] = 3
    with pytest.raises(RustflowError, match="maximum size"):
        execute_pull_steps([step], base_dir=tmp_path / "over", s3_client=client)
    assert not (tmp_path / "over/b").exists()
    assert len(client.bodies) == 4 and all(body.closed for body in client.bodies)


def test_working_directory_step_rejects_regular_files(tmp_path: Path) -> None:
    from rustflow import set_working_directory_step

    (tmp_path / "jobs.py").write_text("pass", encoding="utf-8")
    with pytest.raises(RustflowError, match="not a directory"):
        execute_pull_steps([set_working_directory_step("jobs.py")], base_dir=tmp_path)
    with pytest.raises(RustflowError, match="does not exist"):
        execute_pull_steps([set_working_directory_step("missing")], base_dir=tmp_path)
    (tmp_path / "jobs").mkdir()
    assert execute_pull_steps([set_working_directory_step("jobs")], base_dir=tmp_path) == tmp_path / "jobs"


@pytest.mark.parametrize("kind", ["http_archive", "s3_pull"])
@pytest.mark.parametrize("field,ceiling", [
    ("max_bytes", MAX_ARCHIVE_DOWNLOAD_BYTES),
    ("max_files", MAX_ARCHIVE_FILES),
])
def test_step_limits_are_positive_bounded_integers(kind, field, ceiling, tmp_path, monkeypatch):
    def helper(value):
        kwargs = {field: value}
        if kind == "http_archive":
            return http_archive_step("https://example.org/src.zip", **kwargs)
        return s3_pull_step(bucket="b", **kwargs)

    def no_request(*args, **kwargs):
        pytest.fail("invalid limits must fail before any download")

    monkeypatch.setattr("rustflow.pull._validate_pull_url", no_request)
    client = S3({})
    monkeypatch.setattr(client, "list_objects_v2", no_request)
    assert field not in helper(None)
    for value in (1, ceiling):
        assert helper(value)[field] == value
    for value in (False, True, "1", 0, 1.0, -1, ceiling + 1):
        with pytest.raises(RustflowError, match=field):
            helper(value)
        with pytest.raises(RustflowError, match=field):
            execute_pull_steps([{**helper(None), field: value}], base_dir=tmp_path, s3_client=client)


@pytest.mark.parametrize("kind", ["http_archive", "s3_pull"])
@pytest.mark.parametrize("ext", [".zip", ".tar.gz"])
def test_download_steps_apply_archive_entry_limit(kind, ext, tmp_path, monkeypatch):
    if ext == ".zip":
        data = _zip(a=b"x", b=b"y")
    else:
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as archive:
            for name in ("a", "b"):
                member = tarfile.TarInfo(name)
                member.size = 1
                archive.addfile(member, io.BytesIO(b"x"))
        data = buf.getvalue()
    key = f"app{ext}"
    client = S3({key: data})
    if kind == "s3_pull":
        step = s3_pull_step(bucket="b", prefix=key, max_files=1)
    else:
        class Opener:
            def open(self, *args, **kwargs):
                return io.BytesIO(data)

        monkeypatch.setattr(urllib.request, "build_opener", lambda *args: Opener())
        step = http_archive_step(
            f"https://example.org/{key}", allow_private_network=True, max_files=1
        )
    with pytest.raises(RustflowError, match="maximum file count"):
        execute_pull_steps([step], base_dir=tmp_path / "over", s3_client=client)
    assert not (tmp_path / "over/b").exists()
    step["max_files"] = 2
    step["max_bytes"] = len(data)
    execute_pull_steps([step], base_dir=tmp_path / "ok", s3_client=client)
    assert (tmp_path / "ok/b").is_file()


def test_s3_file_limit_counts_files_across_the_whole_step(tmp_path: Path) -> None:
    client = S3({"src/a": b"1", "src/b": b"2"})
    step = s3_pull_step(bucket="b", prefix="src", max_files=1)
    with pytest.raises(RustflowError, match="maximum file count"):
        execute_pull_steps([step], base_dir=tmp_path, s3_client=client)
    assert len(client.bodies) == 1


def test_supplied_s3_client_stays_open_for_reuse(tmp_path):
    class Supplied(S3):
        def close(self):
            pytest.fail("the caller owns the injected client")

    client = Supplied({"a": b"data"})
    execute_pull_steps([s3_pull_step(bucket="b")], base_dir=tmp_path, s3_client=client)
    assert (tmp_path / "a").read_bytes() == b"data"


@pytest.mark.parametrize("failure", ["interrupted", "overflow", "none"])
def test_s3_prefix_file_is_replaced_only_after_complete_download(tmp_path, failure):
    target = tmp_path / "job"
    target.write_bytes(b"previous")

    class StreamingBody(io.BytesIO):
        def read(self, n: int = -1) -> bytes:
            assert 0 < n <= 64 * 1024
            # The old file stays available until the stream has been consumed.
            assert target.read_bytes() == b"previous"
            if self.tell() and failure == "interrupted":
                raise OSError("disconnected")
            return super().read(n)

    class Client(S3):
        def get_object(self, *, Bucket, Key):
            self.bodies.append(StreamingBody(self.objects[Key]))
            return {"Body": self.bodies[-1]}

    payload = b"x" * 100_000
    client = Client({"src/job": payload})
    step = s3_pull_step(bucket="b", prefix="src", max_bytes=len(payload) - int(failure == "overflow"))
    if failure != "none":
        with pytest.raises(OSError if failure == "interrupted" else RustflowError):
            execute_pull_steps([step], base_dir=tmp_path, s3_client=client)
        assert target.read_bytes() == b"previous"
    else:
        execute_pull_steps([step], base_dir=tmp_path, s3_client=client)
        assert target.read_bytes() == payload
    assert list(tmp_path.iterdir()) == [target]
    assert client.bodies[0].closed


def test_replacement_failure_keeps_existing_file_and_removes_staging_file(tmp_path, monkeypatch):
    target = tmp_path / "job"
    target.write_bytes(b"old")

    def reject(source, destination):
        assert Path(source).read_bytes() == b"new"
        assert destination == target
        raise PermissionError("in use")

    monkeypatch.setattr("rustflow.pull.os.replace", reject)
    with pytest.raises(PermissionError, match="in use"):
        execute_pull_steps(
            [s3_pull_step(bucket="b", prefix="src")], base_dir=tmp_path,
            s3_client=S3({"src/job": b"new"}),
        )
    assert target.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [target]


@pytest.mark.parametrize("format", ["zip", "tar", "invalid"])
@pytest.mark.parametrize("kind", ["s3_pull", "http_archive"])
def test_large_archives_spill_and_close_on_success_or_error(format, kind, tmp_path, monkeypatch):
    import tempfile

    if format == "zip":
        payload = _zip(job=b"source")
    elif format == "tar":
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as archive:
            member = tarfile.TarInfo("job")
            member.size = 6
            archive.addfile(member, io.BytesIO(b"source"))
        payload = buf.getvalue()
    else:
        payload = b"not an archive" * 100

    client = S3({"app.zip" if format == "zip" else "app.tgz": payload})
    if kind == "http_archive":
        class Opener:
            def open(self, *args, **kwargs):
                return io.BytesIO(payload)

        monkeypatch.setattr(urllib.request, "build_opener", lambda *args: Opener())
        # A signed URL may have no extension. Format detection must rewind the stream.
        step = http_archive_step("https://example.org/download?id=1", allow_private_network=True)
    else:
        step = s3_pull_step(bucket="b", prefix=next(iter(client.objects)))

    files = []
    create = tempfile.TemporaryFile

    def record_tempfile(*args, **kwargs):
        files.append(create(*args, **kwargs))
        return files[-1]

    monkeypatch.setattr(tempfile, "TemporaryFile", record_tempfile)
    monkeypatch.setattr("rustflow.pull._ARCHIVE_SPOOL_BYTES", 32)
    if format == "invalid":
        with pytest.raises(RustflowError, match="archive format"):
            execute_pull_steps([step], base_dir=tmp_path, s3_client=client)
    else:
        execute_pull_steps([step], base_dir=tmp_path, s3_client=client)
        assert (tmp_path / "job").read_bytes() == b"source"
    assert files and all(f.closed for f in files)
    assert all(body.closed for body in client.bodies)


@pytest.mark.parametrize("format", ["zip", "tar"])
def test_extraction_budget_cannot_truncate_an_existing_file(tmp_path, format):
    from rustflow.pull import _safe_extract_zip, _safe_extract_tar

    old = tmp_path / "job"
    old.write_bytes(b"old")
    payload = b"x" * 100_000
    if format == "zip":
        data = _zip(job=payload)
        extract = _safe_extract_zip
    else:
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as archive:
            member = tarfile.TarInfo("job")
            member.size = len(payload)
            archive.addfile(member, io.BytesIO(payload))
        data = buf.getvalue()
        extract = _safe_extract_tar

    with pytest.raises(RustflowError, match="maximum extracted size"):
        extract(data, tmp_path, max_extracted_bytes=len(payload) - 1)
    assert old.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [old]
    extract(data, tmp_path, max_extracted_bytes=len(payload))
    assert old.read_bytes() == payload


@pytest.mark.parametrize("value", ["false", "0", 1, [], None])
def test_private_download_opt_in_requires_a_boolean(value, tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("invalid private-network options must fail before URL checks")

    monkeypatch.setattr("rustflow.pull._validate_pull_url", forbidden)
    url = "https://example.org/download"
    with pytest.raises(RustflowError, match="allow_private_network"):
        http_archive_step(url, allow_private_network=value)
    with pytest.raises(RustflowError, match="allow_private_network"):
        execute_pull_steps(
            [{"kind": "http_archive", "url": url, "allow_private_network": value}], base_dir=tmp_path
        )


def test_download_errors_close_response_and_omit_temporary_url(tmp_path, monkeypatch):
    import traceback
    import urllib.error

    url = "https://example.org/temporary-link.zip?code=query-placeholder"
    error_body = io.BytesIO(b"server response")
    error = urllib.error.HTTPError(url, 403, "reason-placeholder", {}, error_body)

    class Opener:
        def open(self, *args, **kwargs):
            raise error

    monkeypatch.setattr(urllib.request, "build_opener", lambda *args: Opener())
    with pytest.raises(RustflowError, match="HTTP 403") as caught:
        execute_pull_steps([http_archive_step(url, allow_private_network=True)], base_dir=tmp_path)
    rendered = "".join(traceback.format_exception(caught.value))
    assert "query-placeholder" not in rendered
    assert "reason-placeholder" not in rendered
    assert error_body.closed


@pytest.mark.parametrize("url", [
    "https:///src?code=query-placeholder",
    "https://[bad/src?code=query-placeholder",
    "https://example.org:bad/src?code=query-placeholder",
    "file:///code?code=query-placeholder",
])
def test_invalid_archive_addresses_do_not_echo_parameters(tmp_path, url):
    with pytest.raises(RustflowError) as caught:
        execute_pull_steps([http_archive_step(url, allow_private_network=True)], base_dir=tmp_path)
    assert "query-placeholder" not in str(caught.value)


def test_bad_zip_member_cannot_replace_an_existing_file(tmp_path):
    from rustflow.pull import _safe_extract_zip

    old = tmp_path / "job"
    old.write_bytes(b"old")
    data = _zip(job=b"original content").replace(b"original content", b"modified content")
    with pytest.raises(zipfile.BadZipFile):
        _safe_extract_zip(data, tmp_path)
    assert old.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [old]
