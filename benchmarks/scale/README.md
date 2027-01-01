# Five-service order ETL benchmark

The driver submits a workflow to a running service and waits for the
terminal state through the public API. The five dependent tasks call the
same functions from [workloads.py](../workloads.py). They generate 1,000
synthetic orders, validate, convert amounts, aggregate and publish a
report. The client computes the expected digest before timing. A different
digest fails the final task. The independent Python reference executes the
same batches serially without an API or persistence.

## Reproduce

Use Python 3.12, Docker on Linux x86-64 with at least 14 logical CPUs
visible to the daemon, and space for the images and ephemeral databases.
The measurement host provided 30 GiB to Docker. Run from the repository
root. Build and pull steps require Internet access. The benchmark uses
internal networks without published ports, bind mounts or Docker socket
access from the containers.

```sh
python benchmarks/scale/test_protocol.py
python benchmarks/scale/prepare.py
python benchmarks/scale/prepare.py --check
mkdir -p target/scale
for name in rustflow windmill airflow prefect dagster python; do
    python benchmarks/scale/launch.py "$name" --smoke --output "target/scale/$name-smoke.jsonl" || exit 1
done
for name in rustflow windmill airflow prefect dagster python; do
    python benchmarks/scale/launch.py "$name" --output "target/scale/$name.jsonl" || exit 1
done
```

The builder accepts `--assets DIR` for previously downloaded v0.6.6 Linux
packages. It checks their SHA-256 digests, uses pinned image manifests and
checks installed package versions against the lists from the measurement
containers. The service tags are local to Docker. The launcher copies
only the benchmark Python files, creates a new database per engine and
removes that installation on exit. Use a fresh output name for each run.
A failed attempt leaves an incomplete file with suffix `.partial`.

## Execution policy

- Run installations sequentially. Pin service processes including workers
  to CPUs 0–7, PostgreSQL to 8–11 and the load generator to 12–13. These
  masks do not reserve CPU time from other programs. Keep the host idle.
- Include two warm-up workflows in the database checks and exclude them
  from the figures. Run three trials with client counts in the orders
  (1, 4, 16), (4, 16, 1), (16, 1, 4). The respective sample counts per
  trial are 20, 76 and 240. Each client starts its next run when the
  previous run reaches a terminal state. Smoke mode runs one wave per
  concurrency level with one request per client.
- `elapsed_s` measures the whole group, including dispatch and draining the
  last request. Each `samples` row contains a batch ID, submit response
  time in milliseconds (null for Python) and total time to observe success
  in milliseconds. The client sleeps 100 ms before each status query.
  The total includes HTTP overhead and detection lag. Do not subtract a
  fixed correction or interpret it as CPU time.
- Require distinct run IDs and successful final states. After each test,
  query the service's own PostgreSQL tables for 1,010 successful runs and
  5,050 successful task records including warm-up. The launcher rejects
  missing or extra completions. Each engine keeps its normal intermediate
  data path and process model.

| Engine | Submission and execution |
|---|---|
| rustflow | HTTP deployment run, one process worker with 16 slots, release CLI and Python wheel, gRPC task reporting |
| Windmill | Deployed [OpenFlow](https://www.windmill.dev/docs/openflow) with five inline Python modules and 16 default worker containers sharing the CPU mask |
| Apache Airflow | [Public API](https://airflow.apache.org/docs/apache-airflow/stable/security/api.html), TaskFlow DAG, LocalExecutor, 16 slots, 0.2 s scheduler idle sleep, XCom |
| Prefect | Deployment API, backed by a server and `flow.serve` with 16 slots and a 1 s runner poll setting |
| Dagster | GraphQL launch, webserver, immediate run coordinator, separate run processes using the in-process step executor |

The protocol tests these configurations. Task serialization, dispatch
policy, authentication and log persistence differ across engines. Setup,
cold starts, retries, cache hits and multi-machine scaling need separate
experiments.
