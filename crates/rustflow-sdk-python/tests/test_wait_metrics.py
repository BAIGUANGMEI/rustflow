"""Check the public scrape, the operator-only summary and the absence of payload labels."""

import json
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

import pytest

from rustflow import Waits
from rustflow_test_support import recovery_server


def test_wait_metrics_and_summary(tmp_path):
    token, reader, key = uuid4().hex, uuid4().hex, uuid4().hex
    cfg = tmp_path / "monitoring.toml"
    cfg.write_text(
        f'[[server.scoped_keys]]\nname="review"\nkey="{token}"\nrole="operator"\n'
        f'[[server.scoped_keys]]\nname="read"\nkey="{reader}"\nrole="viewer"\n',
        encoding="utf8",
    )
    with recovery_server(tmp_path, False, config=cfg) as url:
        endpoint = url + "/api/v1/waits/summary"

        def read(api_key):
            req = Request(endpoint, headers={"Authorization": "Bearer " + api_key})
            with urlopen(req, timeout=5) as response:
                assert response.headers["cache-control"] == "no-store"
                return json.load(response)

        assert not any(read(token).values())
        with pytest.raises(HTTPError) as denied:
            read(reader)
        assert denied.value.code == 403
        waits = Waits(key, version="1", api_url=url, api_key=token)
        waits.timer("expired", 0)
        waits.timer("later", 60)
        waits.open_signal("input")
        waits.request_approval("review", "hidden prompt")
        waits.request_approval("old", "expired prompt", timeout=0)
        stats = read(token)
        assert stats.pop("oldest_pending_ms") >= 0
        assert stats == dict(timers=1, signals=1, approvals=1, ready_runs=0, blocked_runs=0)
        waits.send_signal("input", "hidden payload", request_id="some-id")
        assert read(token)["signals"] == 0
        with urlopen(url + "/metrics", timeout=5) as response:
            text = response.read().decode()
        assert 'rustflow_wait_pending{kind="approval"} 1\n' in text
        assert 'rustflow_wait_pending{kind="signal"} 0\n' in text
        assert 'rustflow_wait_pending{kind="timer"} 1\n' in text
        assert 'rustflow_wait_wake_runs{status="blocked"} 0\n' in text
        assert "rustflow_wait_wake_failures_total 0\n" in text
        assert not any(s in text for s in (key, "hidden", "some-id", token))
