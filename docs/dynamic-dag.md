# Dynamic DAGs

Use a fresh `DAG` inside each flow. Add tasks by key and pass the returned
`NodeRef` in task arguments. The Python SDK uses the Rust readiness scheduler,
then submits ordinary tasks with their upstream task run IDs. Each task keeps
its normal retry, cache and concurrency policy.

```python
from rustflow import DAG, task, flow

@task
def double(value):
    return 2 * value

@task
def combine(values):
    return sum(values)

@flow
def dynamic(values):
    dag = DAG(max_in_flight=8)
    items = [dag.add(f"part-{i}", double, n) for i, n in enumerate(values)]
    total = dag.add("total", combine, items)
    if dag.run()["total"] > 0:
        dag.add("extra", double, total)
    return dag.run()
```

- `dag.ref("key")` allows forward references. Use `after=[ref]` to order tasks
  without passing data. References can occur in lists, tuples and dictionary
  values. Keys are unique within a DAG.
- Each call to `run()` validates all newly added nodes for missing inputs and
  cycles before dispatch. It returns all results in declaration order. Add
  nodes between calls to extend the graph without rerunning earlier stages.
- `max_in_flight` bounds submissions (default 16). The flow's executor also
  limits concurrency. Blocking on a DAG from its own task pool is rejected.
- After a task error the driver stops admitting work, drains active tasks
  and propagates the failure. A failed instance cannot be reused.
- Planning happens within one flow process. A deployment worker starts that
  flow. Individual nodes do not require separate worker registrations.

## Rust

`rustflow_sdk_rust::DagScheduler::new(&[vec![], vec![0]])` validates parent
indices. Claim indices with `take_ready()`, call `finish(index)` only after
success and use `push(&[parent])` to append a node while running. Empty readiness
with `is_complete() == false` means other nodes are still in flight. The caller
owns execution and error handling.

## Branching and switching

```python
selected = dag.branch("path", boolean_ref, task_a, task_b, value)
routed = dag.switch("route", string_ref, {"fast": fast_task, "slow": slow_task},
                    selected, default=fallback_task)
dag.add("join", consume, routed)
```

Selectors can be literals or node results. Branch requires a real boolean.
Switch uses exact string keys and fails on an unknown key without a default.
Pass task definitions, not submitted calls. Only the chosen task runs and its
result feeds the join. Inputs shared by both branches are dependencies and
always run. The selector is consumed by the router. Pass it again explicitly
if the selected task needs it. `dag.decisions` reports selected keys.

## Bounded loops

```python
last = dag.loop("advance", start_ref, advance, while_=lambda x: x < 10, max_iterations=20)
dag.add("consume", consume, last)
```

The predicate runs before each iteration in the driver. Use a pure, synchronous
function returning a boolean. Each successful body result becomes the next input.
A zero-iteration loop forwards its initial value and dependencies. When the
predicate is still true at the limit, `LoopLimitExceeded` stops the DAG before
downstream tasks can run. Inspect `dag.iterations` for completed counts. Each
iteration creates a new task, so the recorded graph remains acyclic.

## Dynamic map and tree reduction

```python
parts = dag.map("parts", transform, list_ref, max_items=50_000)
total = dag.reduce("total", sum_chunk, parts, fan_in=32)
```

Map expands a list or tuple, including an upstream result. Results stay in
input order even when tasks finish out of order. The graph-wide submission
limit applies across the expansion. The default input cap is 100,000 items.
Results and task handles stay in memory. Use a separate flow for each page
when working sets are larger than the available memory.

A reducer accepts one ordered list and returns a single value. Each level
reduces consecutive groups of at most `fan_in` (default 16, minimum 2) until
one value remains. Choose an associative operation that accepts its own
output values. An empty map submits no work. An empty reduction calls the
reducer once with an empty list. Direct map outputs feed only the matching
items or groups at the next level.

## Nested flow runs

```python
child = dag.subflow("part", child_flow, input_ref)
dag.add("next", consume, child)
```

Pass a sync or async `@flow`. A task in the parent holds one submission slot
until the child finishes and supplies the parent task ID for run history.
The child inherits the root run ID and uses its own task executor. Child
exceptions fail the parent task and block dependent nodes. Each nested DAG
has its own concurrency limit. Account for their combined resource usage.
Children execute in the current process. Stopping a parent does not forcibly
interrupt already running Python code.

## Resume a graph

```python
from rustflow import DAG, DurableExecution, flow, task

@task
def advance(n):
    return n + 1

@flow
def process(execution_id: str, values: list[int]):
    state = DurableExecution(execution_id, version="v1")
    dag = DAG(durable=state, max_in_flight=8)
    parts = dag.map("parts", advance, values)
    highest = max(dag.run()["parts"], default=0)
    dag.add("next", advance, highest, after=[parts])
    return dag.run()["next"]
```

Use a unique execution ID per logical graph. Rebuild it from the start with
the same ID, definition version, stage boundaries, registration order and JSON
inputs. Each nonempty stage checks its plan fingerprint before dispatch. It
includes the operations' names, arguments, reference positions, explicit edges,
route tables and loop and expansion limits. Change the version and start a new
execution when code or captured values change. The SDK does not hash source
code or restore Python stacks. Keep driver code and predicates deterministic,
avoid mutating inputs and return JSON values within the checkpoint size limit.

A committed task result is reusable at its own coordinate, including a
subflow result, loop iteration, map slot or tree reduction group. Recorded
loop decisions are reused. Branches reselect from the same inputs. Replayed
steps appear in `dag.reused_steps` and do not create task runs or attach old
task IDs. Use `DAG.step_key("parts", slot=2)` to identify the third item.
All coordinates (`iteration`, `level`, `slot`) start at zero.

A task can fail or a process can die after claiming work. An unconfirmed
claim stops the next attempt with `StepInDoubt`, including its key and
revision. Verify the previous writer has stopped and reconcile external
effects before using `resolve` or `allow_retry`. Keep external actions
idempotent. See [durable execution](durable-execution.md) for the resume API
and reconciliation procedure. Durable mode adds checkpoint traffic per task
and stores results on the server. Leave it off for ephemeral graphs.

## Reproduce the scale and recovery checks

Run `cargo run --release -p rustflow-core --example dag_scale -- 1000000 5`
to print five CSV samples per shape. The chain measures validation after
constructing the input. The fan builds a root, one million leaves and a join
while the root is running. Execution measures readiness and completion calls.
These timings exclude the SDK, RPC, database and user work.

For the end-to-end check, build the CLI, install the matching SDK and pytest,
and set `RUSTFLOW_TEST_DAG_ITEMS=1000`. Run
`python -m pytest -q -s crates/rustflow-sdk-python/tests/test_dynamic_scale.py`.
The flow uses 16 submission slots. One source produces the sequence, each map
task increments one number and a tree sums groups of 16. Timing covers the
whole flow call, including task recording. The check then reads the history
and verifies the sum, task count and terminal states. It runs without
checkpointing, on one host. At 1,000 inputs expect 1,069 recorded tasks.

Run `python -m pytest -q crates/rustflow-sdk-python/tests/test_durable_restart.py`
for the separate crash test. A worker process exits during the third of four
mapped items, then the API is killed. The test starts a new API on the same
database, reconciles the pending result from a side-effect log and resumes
on a fresh worker. It checks that each item ran once and the sum is correct.

Both commands start an isolated SQLite server. To cover PostgreSQL as well,
set `RUSTFLOW_TEST_RECOVERY_POSTGRES_URL` to a disposable test database.
Tests migrate and write to that database. Never use a live instance.

## Diagram snapshots

Call `dag.to_mermaid()` between stages to generate a Mermaid flowchart.
Save it in a Mermaid code block or use a local renderer. For example,
capture a snapshot before requesting [human approval](durable-waits.md)
and another after adding the newly selected tasks. Export validates
the graph without executing code. Nodes show their names, operation kinds
and completion state. Expanded maps and loops stay compact with counts.
Boolean branch choices are visible. Arbitrary switch keys, arguments and
task return values are omitted. Keep sensitive data out of node names.
Names are rendered as text, with punctuation outside a small safe set
shown as Unicode code points.
