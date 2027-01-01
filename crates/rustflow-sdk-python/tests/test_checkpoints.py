"""Exercise durable checkpoints against a real rustflow server."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from rustflow import CheckpointConflict, Checkpoints, RustflowError, flow


def test_checkpoint_roundtrip_and_conflict(rustflow_server):
    @flow(api_url=rustflow_server)
    def write():
        state = Checkpoints("same-work")
        assert state.load("cursor") is None
        record = state.save("cursor", None)
        assert record.value is None and record.revision == 1

    write()
    state = Checkpoints("same-work", api_url=rustflow_server)
    assert state.load("cursor").value is None
    with pytest.raises(CheckpointConflict):
        state.save("cursor", "already exists")

    def advance(i):
        try:
            return state.save("cursor", {"part": i, "label": "一"}, expected_revision=1)
        except CheckpointConflict:
            return None

    with ThreadPoolExecutor(6) as pool:
        wins = list(filter(None, pool.map(advance, range(6))))
    assert wins == [state.load("cursor")]
    assert wins[0].revision == 2
    assert "label" not in repr(wins[0])


def test_invalid_checkpoint_never_becomes_lossy():
    with pytest.raises(ValueError):
        Checkpoints("../")
    state = Checkpoints("valid")
    for value in [(1, 2), float("nan"), {1: 2}, 2**64, {1, 2}, "\ud800"]:
        with pytest.raises(ValueError):
            state.save("k", value)
    for revision in [True, -1, 2**63-1, 2.5]:
        with pytest.raises(ValueError):
            state.save("k", "x", expected_revision=revision)
    with pytest.raises(ValueError):
        state.load("a/b")


@pytest.mark.parametrize("status,payload", [(404, {}), (403, {}), (200, {"revision": 1})])
def test_checkpoint_rejects_unknown_responses(monkeypatch, status, payload):
    monkeypatch.setattr("rustflow.checkpoints._request_json", lambda *a: (status, payload))
    with pytest.raises(RustflowError):
        Checkpoints("key").load("step")

def test_checkpoint_cli_metadata_and_fetch(rustflow_server):
    import json
    import subprocess
    from rustflow_test_support import cli_bin

    def cli(action, *args):
        out = subprocess.check_output([cli_bin(), "checkpoint", action, "cli-check", *args,
                                       "--api-url", rustflow_server, "--json"])
        return json.loads(out)

    state = Checkpoints("cli-check", api_url=rustflow_server)
    for part in ("step-2", "step-1"):
        state.save(part, {"marker": "result"})
    page = cli("list", "--limit", "1")["checkpoints"]
    assert len(page) == 1
    assert set(page[0]) == {"step", "revision", "updated_at_ms"}
    assert page[0]["step"] == "step-1"
    page = cli("list", "--after", page[0]["step"])["checkpoints"]
    assert [item["step"] for item in page] == ["step-2"]
    assert cli("get", "step-2")["value"] == {"marker": "result"}

def test_checkpoint_wire_round_trip(rustflow_server):
    state = Checkpoints("wire", api_url=rustflow_server)
    # The server applies its 1 MiB value limit to compact UTF-8, not ASCII escapes.
    values = {"text": "\U00010437" * 200_000, "bounds": [-(2**63), 2**64 - 1],
              "fractions": [i / 107 for i in range(1, 107)]}
    stored = state.save("payload", values)
    assert stored.value["fractions"] == values["fractions"]
    assert state.load("payload").value == values
