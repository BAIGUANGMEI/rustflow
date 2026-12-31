"""Flow deployment defaults may seed new routing records but never reconfigure existing ones."""

import urllib.parse

from rustflow import decorators, flow
from rustflow_test_support import http_json


def test_operator_updates_between_lookup_and_registration_survive(monkeypatch, rustflow_server):
    @flow(api_url=rustflow_server)
    def sample():
        pass

    pools = rustflow_server + "/api/v1/work-pools"
    pool_name = "a+b & 操作/1"
    queue_name = "hot? /# 的"
    owner = {}
    reads = []
    original = decorators._http_json

    def interleave(method, url, *args, **kwargs):
        result = original(method, url, *args, **kwargs)
        if method != "GET":
            return result
        path, _, query = url.partition("?")
        reads.append(urllib.parse.parse_qs(query).get("name"))
        # Simulate another writer committing just after the SDK read an empty list.
        if path == pools:
            assert result[1]["work_pools"] == []
            owner["pool"] = http_json("POST", pools, {
                "name": pool_name, "pool_type": "docker", "paused": True,
                "base_job_template": {"image": "operator:1"},
            })[1]["work_pool"]
        elif path.endswith("/queues"):
            assert result[1]["work_queues"] == []
            owner["queue"] = http_json("POST", path, {
                "name": queue_name, "priority": 7, "paused": True,
                "concurrency_limit": 3, "description": "managed by operator",
            })[1]["work_queue"]
        return result

    monkeypatch.setattr(decorators, "_http_json", interleave)
    dep = sample.deploy("daily", entrypoint="job.py:sample", work_pool=pool_name, work_queue=queue_name)
    assert dep["work_pool_id"] == owner["pool"]["id"]
    assert dep["work_queue_id"] == owner["queue"]["id"]
    queues = f"{pools}/{dep['work_pool_id']}/queues"
    assert http_json("GET", pools)[1]["work_pools"] == [owner["pool"]]
    assert http_json("GET", queues)[1]["work_queues"] == [owner["queue"]]
    assert reads == [[pool_name], [queue_name]]


def test_older_server_ignoring_exact_name_filter_is_still_paginated(monkeypatch):
    @flow
    def sample():
        pass

    offsets = []

    def legacy(method, url, token, body=None, **kwargs):
        path, _, query = url.partition("?")
        if method == "GET" and path.endswith("/work-pools"):
            params = urllib.parse.parse_qs(query)
            offset = int(params["offset"][0])
            offsets.append(offset)
            page = [{"name": str(i), "id": str(i)} for i in range(offset, min(201, offset + 200))]
            return 200, {"work_pools": page}
        if method == "GET" and path.endswith("/work-pools/200/queues"):
            return 200, {"work_queues": [{"name": "other", "id": "1"}, {"name": "queue", "id": "2"}]}
        if path.endswith("/flows"):
            return 200, {"flow": {"id": "flow"}}
        if path.endswith("/deployments"):
            return 200, {"deployment": body}
        raise AssertionError(f"unexpected write to {url}")

    monkeypatch.setattr(decorators, "_http_json", legacy)
    dep = sample.deploy("daily", entrypoint="job.py:sample", work_pool="200", work_queue="queue")
    assert offsets == [0, 200]
    assert dep["work_pool_id"] == "200"
    assert dep["work_queue_id"] == "2"
