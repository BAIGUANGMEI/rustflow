"""Malformed SDK inputs must fail before any deployment registration request."""

import pytest

from rustflow import RustflowError, flow
from rustflow import decorators


@pytest.mark.parametrize("method", ["deploy", "serve"])
@pytest.mark.parametrize(
    ("options", "field"),
    [
        ({"parameters": []}, "parameters"),
        ({"work_queue": "  "}, "work_queue"),
        ({"work_queue": 123}, "work_queue"),
        ({"collision_strategy": "ignore"}, "collision_strategy"),
        ({"misfire_policy": "never"}, "misfire_policy"),
        ({"cron": ""}, "cron"),
        ({"rrule": "    "}, "rrule"),
        ({"schedules": [{"kind": "cron", "timezone": "UTC"}]}, "expression"),
        ({"schedules": [{"kind": "rrule", "rrule": "FREQ=DAILY"}]}, "timezone"),
        ({"schedules": [{"kind": "other"}]}, "kind"),
        ({"pull_steps": {}}, "pull_steps"),
        ({"pull_steps": [None]}, "pull_steps"),
        ({"pull_steps": [{}]}, "pull_steps"),
        ({"pull_steps": [{"kind": "unknown"}]}, "kind"),
        ({"pull_steps": [{"kind": "set_working_directory", "directory": "  "}]}, "directory"),
        ({"pull_steps": [{"kind": "git_clone", "repository": ""}]}, "repository"),
        ({"pull_steps": [{"kind": "git_clone", "repository": "repo", "max_bytes": 3}]}, "max_bytes"),
        ({"pull_steps": [{"kind": "s3_pull"}]}, "bucket"),
        ({"pull_steps": [{"kind": "s3_pull", "bucket": "b", "prefix": None}]}, "prefix"),
        ({"pull_steps": [{"kind": "s3_pull", "bucket": "b", "max_files": 0}]}, "max_files"),
        ({"pull_steps": [{"kind": "http_archive", "url": "file:///src"}]}, "url"),
        ({"pull_steps": [{"kind": "http_archive", "url": "https://invalid host/code"}]}, "url"),
        ({"pull_steps": [{"kind": "http_archive", "url": "https://a", "max_bytes": True}]}, "max_bytes"),
        ({"pull_steps": [{"kind": "http_archive", "url": "https://a", "allow_private_network": True}]}, "allow_private_network"),
        ({"pull_steps": [{"kind": "s3_pull", "bucket": "b", "credentials_block": []}]}, "credentials_block"),
        ({"schedules": {}}, "schedules"),
        ({"schedules": [False]}, "schedules"),
        ({"schedules": [{"kind": "interval", "seconds": 0}]}, "interval"),
        ({"interval": 0}, "interval"),
        ({"interval": 1.5}, "interval"),
        ({"concurrency_limit": 0}, "concurrency_limit"),
        ({"catchup_window_secs": -1}, "catchup_window_secs"),
        ({"late_run_expiration_secs": -1}, "late_run_expiration_secs"),
    ],
)
def test_invalid_deployments_do_not_make_http_requests(monkeypatch, method, options, field):
    @flow
    def sample():
        pass

    def forbidden(*args, **kwargs):
        pytest.fail("invalid configuration must not register a flow, pool or queue")

    monkeypatch.setattr(decorators, "_http_json", forbidden)
    with pytest.raises(RustflowError, match=field):
        getattr(sample, method)(
            "invalid-config", work_pool="intended", entrypoint="jobs.py:sample", **options
        )


def test_queue_cannot_be_silently_ignored_without_a_pool(monkeypatch):
    @flow
    def sample():
        pass

    monkeypatch.setattr(decorators, "_http_json", lambda *a, **kw: pytest.fail("unexpected HTTP"))
    with pytest.raises(RustflowError, match="work_pool"):
        sample.deploy("orphan-queue", entrypoint="job.py:sample", work_pool="", work_queue="important")


@pytest.mark.parametrize("interval", [60, 60.0, "60"])
def test_whole_second_intervals_preserve_their_value(interval):
    schedule, schedules = decorators._normalize_schedules(
        cron=None, interval=interval, rrule=None, schedules=None, timezone_name="UTC",
    )
    assert schedule == {"kind": "interval", "seconds": 60, "anchor_time": None}
    assert type(schedule["seconds"]) is int
    assert schedules == [schedule]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_concurrent", True), ("max_concurrent", 0), ("max_concurrent", 1.5),
        ("max_concurrent", 2**32), ("max_runs", False), ("max_runs", -1), ("max_runs", 1.5),
        ("poll_interval", 0), ("poll_interval", -0.1), ("poll_interval", float("nan")),
        ("poll_interval", float("inf")), ("poll_interval", "1"), ("worker_name", "   "),
    ],
)
def test_invalid_serve_limits_fail_before_registration(monkeypatch, field, value):
    @flow
    def sample():
        pass

    monkeypatch.setattr(decorators, "_http_json", lambda *a, **kw: pytest.fail("unexpected HTTP"))
    with pytest.raises(RustflowError, match=field):
        sample.serve("invalid", entrypoint="job.py:sample", **{field: value})


@pytest.mark.parametrize("method", ["deploy", "serve"])
@pytest.mark.parametrize(
    ("name", "pool", "field"),
    [("  ", "pool", "deployment_name"), ("daily", "  ", "work_pool"), ("daily", 5, "work_pool")],
)
def test_invalid_routing_names_are_rejected_before_writes(monkeypatch, method, name, pool, field):
    @flow
    def sample():
        pass

    monkeypatch.setattr(decorators, "_http_json", lambda *a, **kw: pytest.fail("unexpected HTTP"))
    with pytest.raises(RustflowError, match=field):
        getattr(sample, method)(name, work_pool=pool, entrypoint="job.py:sample")


@pytest.mark.parametrize("method", ["deploy", "serve"])
@pytest.mark.parametrize("available", [True, False])
def test_limited_pull_requires_server_support_before_writes(monkeypatch, method, available):
    @flow
    def sample():
        pass

    def legacy(method, url, *args, **kwargs):
        assert method == "GET" and url.endswith("/openapi.json")
        if not available:
            raise OSError("not reachable")
        return 200, {"components": {"schemas": {"PullStep": {"oneOf": [{
            "properties": {"kind": {"const": "s3_pull"}, "bucket": {"type": "string"}}
        }]}}}}

    monkeypatch.setattr(decorators, "_http_json", legacy)
    with pytest.raises(RustflowError, match="server.*pull limits"):
        getattr(sample, method)(
            "limited", work_pool="jobs", entrypoint="jobs.py:sample",
            pull_steps=[{"kind": "s3_pull", "bucket": "b", "max_files": 2}],
        )


def test_different_backend_dropping_pull_limits_is_reported(monkeypatch, rustflow_server):
    @flow(api_url=rustflow_server)
    def sample():
        pass

    request = decorators._http_json

    def mixed(method, url, *args, **kwargs):
        if method == "POST" and url.endswith("/deployments"):
            kwargs["body"]["pull_steps"] = [{"kind": "s3_pull", "bucket": "b"}]
        return request(method, url, *args, **kwargs)

    monkeypatch.setattr(decorators, "_http_json", mixed)
    with pytest.raises(RustflowError, match="saved.*pull limits"):
        sample.deploy(
            "limited", work_pool="jobs", entrypoint="jobs.py:sample",
            pull_steps=[{"kind": "s3_pull", "bucket": "b", "max_files": 2}],
        )
