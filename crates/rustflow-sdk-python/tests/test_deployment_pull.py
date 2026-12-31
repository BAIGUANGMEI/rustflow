"""Deployment pull steps across the SDK, HTTP API, storage and process worker."""

import urllib.error

import pytest

from rustflow import flow
from rustflow_test_support import http_json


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
