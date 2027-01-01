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

## External signals

```python
from rustflow import Waits

inbox = Waits("execution-42", version="v1")
inbox.open_signal("ready", timeout=300)
# A producer can now deliver a value from another process.
inbox.send_signal("ready", {"v": 1}, request_id="event-1")
value = inbox.wait_signal("ready", timeout=300)
```

Use `wait_signal_async` in async code. Waiting also registers the mailbox.
If a producer may arrive first, open it explicitly before notifying the
producer. Unregistered destinations return 404. One key accepts one result.
Duplicate deliveries from the same actor with the same request ID and value
acknowledge the stored result. Other deliveries return 409. A replay reads
the same value, including JSON null. Use a new key for the next occurrence.

Register with `kind: "signal"`, an optional `timeout_ms` (omit for no
deadline) and the execution version. Send a JSON body such as
`{"version":"v1","request_id":"event-1","value":null}` via
`POST /api/v1/waits/{execution}/{key}/signal`. An expired wait returns
`timed_out` on inspection and raises `WaitTimeout` in Python. The stored
outcome, including metadata, is limited to 1 MiB.

## Human approval

```python
# Workflow
review = state.waits.wait_approval("review", "Continue to the next stage?", timeout=86400)

# Reviewer in another process, using authenticated credentials
reviewer = Waits(execution_id, version="v1")
reviewer.decide("review", approve=True, request_id="decision-1", comment="Reviewed")
```

Configure authentication before using approvals. Prefer an individual scoped
operator key or Basic Auth user for each reviewer. A shared static token only
identifies the token group. Open-admin mode cannot approve or reject. Viewers
cannot read or resolve waits. Operators and administrators can decide, which
does not enforce a separate reviewer or a two-person rule.

Use `request_approval` to open without waiting. The blocking helpers
`wait_approval` and `wait_approval_async` return the record only on approval.
Rejection raises `ApprovalRejected` with the record attached. Timeout raises
`WaitTimeout`. Either stops the flow unless handled explicitly.

Register `kind: "approval"` with a nonempty `prompt`. Submit a boolean
`approve`, the `version`, a unique `request_id` and an optional `comment`
to `POST /api/v1/waits/{execution}/{key}/decision`. Prompt and comment each
allow up to 4096 UTF-8 bytes. The service records the authenticated actor and
decision time. The first accepted outcome is immutable. The signal endpoint
cannot resolve an approval.

## Release worker capacity

Set `DurableExecution(execution_id, version="v1", suspend_on_wait=True)`
or `Waits(execution_id, version="v1", suspend=True)` in a root deployment.
Pass a string `execution_id` in the deployment parameters. Call waiting
helpers from the flow body, between durable steps. Keep them outside tasks,
`state.run` calls and child flows.

```python
@flow
def suspended(execution_id: str):
    state = DurableExecution(execution_id, version="v1", suspend_on_wait=True)
    value = state.run("first", first)
    signal = state.waits.wait_signal("ready", timeout=3600)
    return state.run("next", advance, value, signal)
```

When a wait is still pending, the flow unwinds, drains submitted tasks and
records a paused state. Python cleanup handlers can run. The worker is then
free for other runs. A background server checks readiness every second and
reschedules the same run with a version check. A signal that arrives between
registration and suspension is still visible. Paused deployments and
deployments with changed routing stay parked until the original route is
active again. A cancelled run cannot be requeued by a late signal.

The next worker starts the function from the top. Protect external effects
with durable steps and idempotency. Reuse compatible code and stable keys.
A timeout or rejection also wakes the flow so its exception handler can run.
Local functions can use the default polling mode without a deployment. For
suspension, upgrade every API and background server as well as the worker SDK.

## Operator commands

Use the same profile or API environment variables as other CLI commands.
Inspect the version and prompt before making a decision. Keep credentials
out of command arguments. Avoid placing sensitive payloads in shell history.

```sh
rustflow wait list --kind approval --limit 20 --json
rustflow wait get execution-42 review --json
rustflow wait decide execution-42 review --version v1 --request-id decision-1 --decision approve --comment "Reviewed"
rustflow wait signal execution-42 ready --version v1 --request-id event-1 --value '{"v":1}'
```

Use `--decision reject` for a negative decision. List shows pending records
without prompts or outcomes. Filter by `approval`, `signal` or `timer`.
Pass the last row's ID and key with `--after-execution ID --after-key KEY`
for another page. The equivalent API is `GET /api/v1/waits` with optional
`kind`, `limit` (1–200), `after_execution` and `after_key` query parameters.
The result is a live view. Refresh from the first page to see new records
sorted before the cursor.

## Cancel an unresolved wait

An authenticated operator can withdraw a pending timer, signal or approval.

```sh
rustflow wait cancel execution-42 review --version v1 --request-id stop-1 --reason "Withdrawn"
```

The command sends `version`, `request_id` and a nonblank `reason` of up
to 4096 UTF-8 bytes to `POST /api/v1/waits/{execution}/{key}/cancel`.
In Python, call `waits.cancel(key, request_id="stop-1", reason="Withdrawn")`.
Cancellation competes with completion under the same atomic update. A late
decision, signal or conflicting cancellation returns 409. A waiting flow
observes `WaitCancelled` (a `FlowCancelledError`) on its next check or
re-entry. The handler can inspect `exc.record.outcome`.

Cancelling a flow run directly is a separate action. It prevents that run
from resuming even if a late signal is recorded. It preserves the logical
wait for inspection or another attempt with the same execution ID.

## Operate waits in the workbench

Open **Waits** in the sidebar. The list loads metadata only. Select an item
to read the prompt and check the execution ID, key, version and deadline in
your selected time zone. The filters use a cursor and show the first 20
entries per page. Refresh to pick up new entries before your current page.

- Select **Approve** or **Reject**, add an optional comment and confirm.
- Use **Send signal** for JSON, including `false`, `null` or a quoted string.
  Use strings to preserve integers beyond JavaScript's safe range.
- Select **Cancel wait**, enter a reason and confirm to withdraw the wait.
  Approval decisions and cancellation require a signed-in operator or admin.

Only the first compatible action can close a wait. A conflict refreshes the
record so you can see the recorded result. If the response is lost, keep
the confirmation open and use **Retry** to resend identical data with the
same request ID. Refresh the wait before starting a new action after a
reload. The browser keeps the retry ID only while the form stays open.

## Inspect a suspended deployment

In **Flow Runs**, open the paused run and select **Inspect wait** to load
the corresponding wait without leaving the run. The panel appears only
for suspended root deployments with a valid execution ID and wait key.
When a worker resumes the run, the next run refresh removes the panel.
Closing the panel has no effect on execution.

Use **Find wait** with an exact execution ID and wait key to inspect a
completed entry. The result shows the actor, request ID and recording time
when available. Identifiers stay out of the browser location and history.
