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
