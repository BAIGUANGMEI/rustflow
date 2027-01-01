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

## Re-enter a workflow safely

```python
from rustflow import DurableExecution, flow, task

@task
def compute(x):
    return x * 2

@flow
def process(execution_id: str, items: list[int]):
    state = DurableExecution(execution_id, version="v1")
    return [state.run(f"item-{i}", compute, item) for i, item in enumerate(items)]
```

Re-enter the flow with the same arguments after interruption. Python starts at
the top. Only calls inside `state.run` are protected. It writes a pending intent
before calling the function, then commits its JSON result using the intent
revision. Calling a previously completed step returns its result without invoking
the function or creating a second task run. Code outside those boundaries runs
again. Commits from a superseded writer fail with `CheckpointConflict`.

Use a stable step key for each operation. The key and explicit version identify
the implementation. A digest covers JSON positional and keyword arguments,
including their calling convention. Dictionary key order is ignored. Pass all
inputs that affect results explicitly, including any dataset version. Closures,
code changes and environment changes are invisible to the digest. Bump the
version for incompatible changes and use a new execution ID. A mismatched
version, input or record format raises `StepMismatch`.

### Reconcile uncertain steps

If a call raises, a worker exits or a result cannot be saved, the intent may be
the only durable record. A later attempt raises `StepInDoubt` with the step key
and revision. Stop the old writer and check the external system using a stable
operation key, for example the execution ID plus the step key.

- If the effect succeeded, call `state.resolve(step, verified_result, expected_revision=revision)`.
- If no effect occurred or a repeat is safe, call `state.allow_retry(step, expected_revision=revision)`.
- If the outcome is unknown, leave it pending.

Then re-enter the workflow. Both decisions require the observed pending revision.
Task-internal retries still follow the wrapped task's policy. For operations with
external effects, disable those retries or implement idempotency at the target.
Use separate keys for manual cursors and managed steps.

## Asynchronous steps

Inside an async flow, use `await state.run_async("part-1", async_compute, item)`
with an async function or an async `@task`. Give parallel calls distinct keys.
The SDK moves blocking checkpoint requests off the event loop. Cancellation
waits for a write already in flight to settle. If the operation was interrupted,
check the persisted state before retrying. A pending intent requires the same
reconciliation as a synchronous step.

## Inspect an execution

```sh
rustflow checkpoint list batch-42 --limit 20 --json
rustflow checkpoint list batch-42 --after item-2 --limit 20 --json
rustflow checkpoint get batch-42 item-2 --json
```

List returns only keys, revisions and update times in database key order.
Pass the last key as `--after` for the next page. The explicit get command
prints the full value. Keep its output out of shared logs.

## Resume a deployment

Give the deployed flow an explicit string parameter named `execution_id` and
use that parameter as the logical checkpoint ID. Assign it once when triggering
the deployment. Use a unique ID per logical job across the entire instance.

1. Verify the old process stopped and the run reached `failed` or `crashed`.
2. Review checkpoint metadata, reconcile pending intents, and verify the current
   deployed code is compatible. The new attempt uses the current deployment's
   code. The server checks the deployment, route, parameters and presence of
   checkpoints. It cannot tell whether user code uses checkpoints consistently.
3. Run `rustflow run resume RUN_UUID --execution-id batch-42 --json`.
4. Inspect the returned flow run. Its parameters come from the source without
   merging changed defaults. A repeated request for the same source returns
   the same attempt, even if it has already finished. If that attempt fails,
   use its own run ID as the source of the next recovery.

Only use this on workflows designed for re-entry. Code outside durable steps
will execute again. The server does not restore Python stacks or local variables.
A resume request does not alter or cancel earlier attempts. The run's root ID
links attempts across failures.

## Test the restart boundary

With the current CLI built and the Python SDK installed in a virtual environment,
run the following from the repository root.

```sh
python -m pytest -v crates/rustflow-sdk-python/tests/test_durable_restart.py
```

SQLite runs by default. Set `RUSTFLOW_CLI_BIN` to select the binary. To include
PostgreSQL, set `RUSTFLOW_TEST_RECOVERY_POSTGRES_URL` to a **disposable** database.
The server applies migrations and the test creates runs, a pool and checkpoints.
The SDK CI job provides its own PostgreSQL 17 service.

The test terminates the job process after writing an external marker but before
committing the second result. It stops the worker and kills the API process.
After restarting the API, the test checks the first result and the pending
intent, reconciles the marker, and resumes on a fresh worker. A second server
restart verifies that a duplicate resume request returns the same completed
attempt. This tests process loss with the database intact. Database loss and
automatic recovery of arbitrary external side effects are outside this test.
