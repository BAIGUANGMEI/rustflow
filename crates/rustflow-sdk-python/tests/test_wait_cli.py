import json
import os
import subprocess
from uuid import uuid4

import pytest

from rustflow import Waits
from rustflow_test_support import cli_bin, recovery_server


def command(url, token, *args, success=True):
    env = dict(os.environ, RUSTFLOW_API_URL=url, RUSTFLOW_API_KEY=token,
               RUSTFLOW_WORKSPACE="default")
    proc = subprocess.run([cli_bin(), "wait", *args, "--json"], env=env, capture_output=True,
                          text=True, timeout=12, encoding="utf8")
    if success:
        assert proc.returncode == 0, proc.stderr
        return json.loads(proc.stdout)
    assert proc.returncode != 0
    assert token not in proc.stderr


@pytest.mark.parametrize("postgres", [False, pytest.param(True, marks=pytest.mark.skipif(
    not os.environ.get("RUSTFLOW_TEST_RECOVERY_POSTGRES_URL"),
    reason="needs an isolated PostgreSQL database",
))], ids=["sqlite", "postgres"])
def test_wait_cli_and_pending_queue(tmp_path, postgres):
    token, reader, key = uuid4().hex, uuid4().hex, uuid4().hex
    config = tmp_path / "wait.toml"
    config.write_text(
        f'[[server.scoped_keys]]\nname="reviewer"\nkey="{token}"\nrole="operator"\n'
        f'[[server.scoped_keys]]\nname="reader"\nkey="{reader}"\nrole="viewer"\n',
        encoding="utf8",
    )
    with recovery_server(tmp_path, postgres, config=config) as url:
        waits = Waits(key, version="v1", api_url=url, api_key=token)
        for name in ("a", "b"):
            waits.request_approval(name, "Private request")
        waits.request_approval("expired", "Timeout", timeout=0)
        waits.open_signal("ready")
        command(url, reader, "list", success=False)
        command(url, token, "list", "--after-key", "a", success=False)
        options = ["list", "--kind", "approval", "--after-execution", key, "--after-key"]
        first = command(url, token, *options, "0", "--limit", "1")["waits"]
        assert [(r["execution_id"], r["key"]) for r in first] == [(key, "a")]
        assert "Private request" not in json.dumps(first)
        page = command(url, token, *options, "a")["waits"]
        assert [r["key"] for r in page if r["execution_id"] == key] == ["b"]
        assert command(url, token, "get", key, "a")["spec"]["prompt"] == "Private request"
        args = ["--version", "v1", "--request-id", "once"]
        for decision, name, status in [("approve", "a", "approved"), ("reject", "b", "rejected")]:
            result = command(url, token, "decide", key, name, *args, "--decision", decision)
            assert result["status"] == status
            assert result["outcome"]["actor"] == "key:reviewer"
        assert not any(r["execution_id"] == key for r in command(
            url, token, *options, "0")["waits"])
        command(url, token, "signal", key, "ready", *args, "--value", '{"ok":true}')
        assert waits.wait_signal("ready") == {"ok": True}
        command(url, token, "signal", key, "ready", *args, "--value", "false", success=False)

def test_wait_cancel_is_a_first_writer_outcome(tmp_path):
    import asyncio
    from rustflow import WaitCancelled, WaitConflict

    token = uuid4().hex
    config = tmp_path / "cancel.toml"
    config.write_text(f'[server]\napi_keys=["{token}"]\n', encoding="utf8")
    with recovery_server(tmp_path, False, config=config) as url:
        state = Waits("cancel-job", version="v1", api_url=url, api_key=token)
        state.timer("timer", 60)
        state.open_signal("signal")
        state.request_approval("review", "Proceed?")
        opts = ["--version", "v1", "--request-id", "withdraw", "--reason", "Stopped"]
        result = command(url, token, "cancel", "cancel-job", "review", *opts)
        assert result["status"] == "cancelled"
        for key in ("timer", "signal", "review"):
            record = state.cancel(key, reason="Stopped", request_id="withdraw")
            assert record.outcome["actor"] == "static-api-key"
            assert record.outcome["value"] == "Stopped"
        with pytest.raises(WaitConflict):
            state.cancel("signal", reason="Changed", request_id="withdraw")
        with pytest.raises(WaitConflict):
            state.send_signal("signal", 3, request_id="late")
        with pytest.raises(WaitConflict):
            state.decide("review", approve=True, request_id="late")
        with pytest.raises(WaitCancelled):
            state.sleep("timer", 60)
        with pytest.raises(WaitCancelled):
            asyncio.run(state.wait_signal_async("signal"))
        with pytest.raises(WaitCancelled):
            state.wait_approval("review", "Proceed?")
        state.timer("already-done", 0)
        with pytest.raises(WaitConflict):
            state.cancel("already-done", reason="Late", request_id="withdraw")
