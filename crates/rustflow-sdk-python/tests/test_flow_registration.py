"""Registering a flow by name must preserve metadata owned by other clients."""

import pytest

from rustflow import flow
from rustflow_test_support import http_json


@pytest.mark.parametrize("operation", ["run", "deploy", "serve"])
def test_running_and_deploying_do_not_clear_labels(rustflow_server, operation):
    @flow(name="preserve-me", api_url=rustflow_server, namespace="metadata")
    def sample():
        return 42

    base = f"{rustflow_server}/api/v1"
    identity = {"name": "preserve-me", "namespace": "metadata"}
    labels = {"team": "finance", "tags": ["daily", "owned"]}
    _, original = http_json("POST", f"{base}/flows", {**identity, "labels": labels})
    original_flow = original["flow"]

    def read():
        _, response = http_json("GET", f"{base}/flows")
        return next(f for f in response["flows"] if f["id"] == original_flow["id"])

    if operation == "run":
        assert sample() == 42
    elif operation == "deploy":
        dep = sample.deploy("registered", work_pool="shared", entrypoint="jobs.py:sample")
        assert dep["flow_id"] == original_flow["id"]
    else:
        assert sample.serve(
            "registered", work_pool="shared", entrypoint="jobs.py:sample", max_runs=0
        ) == 0
    assert read() == original_flow
    _, updated = http_json("POST", f"{base}/flows", {**identity, "labels": {}})
    assert updated["flow"]["labels"] == {}
