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
