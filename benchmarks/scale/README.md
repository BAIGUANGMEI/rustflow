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

## Reproduce the rustflow-only panels

Run these on an otherwise idle host after the five services have stopped.
The published native observations used Windows x86-64. On Windows use
`target/release/rustflow-bench.exe` and set `$env:CRITERION_HOME` to a new
directory in PowerShell. The commands below use a POSIX shell.

```sh
cargo build --locked --release -p rustflow-bench
docker pull postgres:17-alpine
python scripts/check_performance.py target/release/rustflow-bench --profile stress --repeat 3 --output target/scale/sqlite.json
python scripts/check_performance.py target/release/rustflow-bench --profile stress --repeat 3 --postgres --output target/scale/postgres.json
export CRITERION_HOME="$PWD/target/scale/criterion"
cargo bench --locked -p rustflow-orchestration --bench pipeline_bench -- --noplot
cargo bench --locked -p rustflow-services --bench schedule_bench -- --noplot
python benchmarks/scale/criterion_data.py "$CRITERION_HOME" --output target/scale/criterion.json
```

## Audit or regenerate the figures

The first three commands need only the Python standard library and use the
checked-in observations. The renderer uses Matplotlib 3.9.2 and NumPy
1.26.4. To use new measurements, first run `results.py --data target/scale
--write` to create a fresh summary, then pass `--data target/scale` to
`figures.py`. Use a separate output path until the new figures are reviewed.

```sh
python -m unittest discover -s benchmarks/scale
python benchmarks/scale/results.py
python benchmarks/scale/tables.py
python -m pip install matplotlib==3.9.2 numpy==1.26.4
python benchmarks/scale/figures.py --output target/figures --preview
```

The tables check reads the committed data and verifies the numeric rows in
both READMEs, the detailed report and the two website benchmark guides.
Use `tables.py --write` to update those rows when replacing the dataset.
The interactive site chart imports `summary.csv` directly. Review the
surrounding prose separately.

The rate estimate is the median of the three group rates, with whiskers
spanning the smallest and largest measured rates. Completion percentiles
use nearest ranks on pooled observations at each client count. The
strip plot includes all measured workflows at 16 clients. It spreads the
points vertically to expose overlapping times. Client polling can produce
visible bands. Only the Criterion panel shows confidence intervals.
It uses the arithmetic
mean of the 100 per-sample times per iteration and Criterion's 95%
bootstrap interval for that mean.
