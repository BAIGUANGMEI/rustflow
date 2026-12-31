"""Result-store interoperability and cache fallback tests. No cloud credentials required."""

import io
from pathlib import Path

import pytest

from rustflow import CachedResult, LocalResultStore, RustflowError, S3ResultStore
from rustflow.decorators import _try_hydrate_cache


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.reads = []
        self.bodies = []

    def put_object(self, *, Bucket, Key, Body, **kwargs):
        self.objects[Bucket, Key] = Body

    def get_object(self, *, Bucket, Key):
        self.reads.append((Bucket, Key))
        body = io.BytesIO(self.objects[Bucket, Key])
        self.bodies.append(body)
        return {"Body": body}


def test_s3_cache_honors_result_prefix_and_releases_streams() -> None:
    s3 = MemoryS3()
    private = S3ResultStore("bucket", "jobs/private", client=s3)
    other = S3ResultStore("bucket", "jobs/private-copy/", client=s3)
    foreign = other.put("key", "another flow")
    assert not private.supports(foreign)
    with pytest.raises(RustflowError):
        private.get(foreign)
    assert _try_hydrate_cache(foreign, private) == CachedResult(foreign)
    assert not s3.reads

    uri = private.put("key", {"count": 2})
    assert private.supports(uri)
    assert private.get(uri) == {"count": 2}
    assert s3.bodies[0].closed


def test_s3_prefix_roundtrips_uri_delimiters_without_changing_object_key() -> None:
    s3 = MemoryS3()
    prefix = "measurements/100% ready #1?/"
    store = S3ResultStore("bucket", prefix, client=s3)
    uri = store.put("key", 42)
    assert "#" not in uri and "?" not in uri and " " not in uri
    assert store.get(uri) == 42
    assert s3.reads[0][1].startswith(prefix)
    assert not store.supports("s3://bucket/unrelated/key.json")


@pytest.mark.parametrize("payload", [None, b"not JSON", b"[]", b"{}", b'{"format":"json"}'])
def test_unreadable_cache_returns_original_reference(tmp_path: Path, payload) -> None:
    store = LocalResultStore(tmp_path)
    path = tmp_path / "expired.json"
    if payload is not None:
        path.write_bytes(payload)
    uri = path.as_uri()
    with pytest.raises(RustflowError):
        store.get(uri)
    assert _try_hydrate_cache(uri, store) == CachedResult(uri)
    assert store.get(store.put("none", None)) is None


def test_missing_or_corrupt_s3_result_falls_back_to_reference() -> None:
    s3 = MemoryS3()
    store = S3ResultStore("bucket", "flows", client=s3)
    uri = "s3://bucket/flows/object.json"
    assert _try_hydrate_cache(uri, store) == CachedResult(uri)
    s3.objects["bucket", "flows/object.json"] = b"invalid JSON"
    assert _try_hydrate_cache(uri, store) == CachedResult(uri)
    assert s3.bodies[0].closed


def test_s3_percent_escapes_are_decoded_once_and_legacy_prefixes_still_read() -> None:
    s3 = MemoryS3()
    store = S3ResultStore("bucket", "literal%20percent/", client=s3)
    uri = store.put("key", 17)
    assert store.get(uri) == 17
    assert store.get(uri.replace("%2520", "%20")) == 17
    assert not store.supports("s3://bucket/literal%2520percent/%2E%2E/other.json")
    assert not store.supports("s3://[bad")


def test_malformed_local_reference_does_not_break_hydration(tmp_path: Path) -> None:
    store = LocalResultStore(tmp_path)
    for uri in ("file://[bad", "file:///missing%00.json"):
        assert _try_hydrate_cache(uri, store) == CachedResult(uri)
