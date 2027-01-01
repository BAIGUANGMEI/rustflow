# Order ETL measurements · 2027-01-01

[Method and commands](../../../benchmarks/scale/README.md) · [Summary CSV](summary.csv) · [Console checks](verification.txt)

Each service file has nine JSON Lines records, one per timed group. A record
stores the UTC start time, elapsed seconds and samples in input order.
Each sample is `[batch_id, submit_ms, confirmed_ms]`. The last value includes
submission, all five tasks, queueing and the wait to observe completion.
The driver's 100 ms status checks add detection lag.

| Service | Version | Timed workflows | Observations |
|---|---|---:|---|
| rustflow | 0.6.6 | 1,008 | [JSONL](rustflow.jsonl) |
| Windmill | 1.924.2 | 1,008 | [JSONL](windmill.jsonl) |
| Apache Airflow | 3.4.1 | 1,008 | [JSONL](airflow.jsonl) |
| Prefect | 3.10.0 | 1,008 | [JSONL](prefect.jsonl) |
| Dagster | 1.13.35 | 1,008 | [JSONL](dagster.jsonl) |

The console records give the engine, trial, concurrent clients, number of
workflows and elapsed seconds. Each service must pass a database check of
**1,010 successful runs and 5,050 successful tasks** including the two
warm-ups. Each run executes 1,000 synthetic orders. All five services use
identical batch IDs and check a deterministic digest.

The [serial reference](python.jsonl) executes the same 1,008 batches in
three groups of 336. Submission and poll times are null. In the CSV its
rate is batches per second. The task rate is empty because no tasks are
scheduled. Service rates are completed workflows per second. The median
task rate is five times the unrounded median workflow rate.
