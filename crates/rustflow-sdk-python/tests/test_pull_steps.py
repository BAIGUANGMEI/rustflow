"""Regression coverage for the deployment source retrieval steps."""

import io
from pathlib import Path
from typing import Any
import zipfile

import pytest

from rustflow import execute_pull_steps, s3_pull_step
from rustflow.exceptions import RustflowError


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
