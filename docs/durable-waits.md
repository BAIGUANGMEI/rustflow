# Durable waits

Use a unique execution ID per logical job and a different key per wait.
Re-enter with the same ID, key, version and definition after interruption.
The database clock sets the deadline on first registration. An identical
registration returns the existing wait. A changed definition returns HTTP
409 (`WaitConflict`). Records are shared across this instance, including
workspaces, and survive flow history cleanup. Do not put secrets in waits.

```python
from rustflow import DurableExecution, flow

@flow
def example(execution_id: str):
    state = DurableExecution(execution_id, version="v1")
    state.waits.sleep("delay", 30)
    return state.waits.get("delay").status
```

Use `await state.waits.sleep_async("delay", 30)` in an async flow. These
helpers poll in the current process and observe flow cancellation. For a
nonblocking registration, use `state.waits.timer("delay", 30)` and check
`get("delay")` later. The Python duration is in seconds, rounded up to an
integer number of milliseconds. Zero is immediately ready.

## HTTP

Operator credentials are required when authentication is enabled. Use
`PUT /api/v1/waits/{execution}/{key}` with
`{"version":"v1","kind":"timer","timeout_ms":30000}` to register and
`GET` the same URL to inspect. Both return the stored specification,
creation time, deadline, remaining duration (all in milliseconds) and
status (`waiting` or `elapsed`). The maximum duration is 3,650 days.
Identifiers use the same format as [checkpoint IDs](durable-execution.md).
Wait keys are separate from checkpoint keys.
