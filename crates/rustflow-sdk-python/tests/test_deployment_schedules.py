"""Scheduling API behavior as seen by a deployed Python flow."""

from rustflow import flow
from rustflow_test_support import http_json


def test_rrule_deployment_round_trips_the_documented_kind(rustflow_server):
    @flow(api_url=rustflow_server)
    def job():
        pass

    rule = "FREQ=DAILY;BYHOUR=9;BYMINUTE=0;BYSECOND=0"
    dep = job.deploy("daily", rrule=rule, work_pool="daily", entrypoint="jobs.py:job")
    expected = {"kind": "rrule", "rrule": rule, "timezone": "UTC"}
    assert dep["schedules"] == [expected]
    assert dep["schedule"] == expected
    status, result = http_json("GET", f"{rustflow_server}/api/v1/deployments")
    assert status == 200
    assert result["deployments"][0]["schedule"] == expected


def test_preview_understands_both_rrule_spellings(rustflow_server):
    for kind in ("r_rule", "rrule"):
        status, result = http_json(
            "POST", f"{rustflow_server}/api/v1/schedules/preview",
            {"count": 3, "schedules": [{
                "kind": kind, "rrule": "FREQ=DAILY;BYHOUR=9;BYMINUTE=0;BYSECOND=0",
                "timezone": "UTC",
            }]},
        )
        assert status == 200
        assert len(result["occurrences"]) == 3
        assert all("T09:00:00" in ts for ts in result["occurrences"])
