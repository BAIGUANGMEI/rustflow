# Durable execution

## Store an explicit cursor

A logical execution may include several attempts, each with its own flow run ID.
Use an opaque, stable ID for retries of the same work. Assign a fresh ID for new
work. Execution and step names must each match `[A-Za-z0-9][A-Za-z0-9._:-]{0,159}`.

```python
from rustflow import Checkpoints

state = Checkpoints("batch-42")
previous = state.load("cursor")
offset = 0 if previous is None else previous.value["offset"]
revision = 0 if previous is None else previous.revision
# Process the range starting at offset and confirm its output first.
next_offset = offset + 10
state.save("cursor", {"offset": next_offset}, expected_revision=revision)
```

The Python SDK uses the active flow's endpoint and credentials, or the
`RUSTFLOW_API_URL`, `RUSTFLOW_API_KEY` and `RUSTFLOW_WORKSPACE` environment variables.
Explicit `api_url`, `api_key` and `workspace` options override these defaults.
Upgrade the server first. Only an explicit missing checkpoint yields `None`.
A stored null has a revision and `record.value is None`.

A stale writer gets `CheckpointConflict`. After a conflict or lost reply, reload
the checkpoint and reconcile with the output destination. Never blindly advance a
cursor or repeat external effects. Use idempotent output writes. The checkpoint
itself cannot undo or deduplicate changes to a separate system.

Keep values small. Use JSON objects with string keys, arrays, strings, booleans,
finite numbers, 64-bit integers and null. Store external references for large
outputs. Keys and data are shared across this instance and retained independently
of run history. Do not put secrets in them. See the [HTTP contract](api.md#durable-checkpoints).
