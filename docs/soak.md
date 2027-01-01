# Endurance and recovery verification

Use a dedicated machine with Docker, Python 3.11 or newer, a local rustflow
CLI and a wheel for the host platform. Keep it awake and leave Docker running.
The harness creates loopback-only PostgreSQL 17 and Redis 7 containers,
a private SDK install, an authenticated server and one process worker.
It does not read application URLs from the environment. The test requires
a fresh path for the checkpoint file.

```sh
docker pull postgres:17-alpine
docker pull redis:7-alpine
docker pull nats:2-alpine
cargo build --locked -p rustflow-cli --features rustflow-messaging/nats
maturin build --locked --manifest-path crates/rustflow-sdk-python/Cargo.toml --out target/soak-sdk
# Set WHEEL to the resulting file for your platform.
python scripts/soak.py target/debug/rustflow "$WHEEL" --output target/soak.jsonl
```

On Windows add `.exe` to the binary path. For a quick installation check,
use `--seconds 35 --interval 3` with a different output file. The default
duration is 259,200 seconds of monotonic elapsed time with a new business
key every ten seconds. Each key is sent twice to a webhook. Both responses
must contain the same event ID. A reactive rule creates a deployment run.
The worker launches the installed Python SDK in an isolated interpreter.
The task doubles 21 and the process checks the result.

The client checks readiness, the persisted action key, the completed run
and task, a success log and empty delivery queues. The checkpoint about
every ten minutes also verifies cumulative counts and unique IDs. Observed
latency includes the two requests, execution and polling for persisted
results. A worker exit, mismatch, excessive scheduling gap or unconfirmed
cycle fails the test. Use a fresh output file on restart. Do not add
elapsed times from different processes. Only a successful process exit and
a final record with `complete=true` count as a completed run.

## v0.6.6 measurements

The [recorded checkpoints and database counts](performance/0.6.6-soak.json)
come from a Windows debug build with the local services above. The
72-hour test was stopped early and remains unverified. The last automatic
checkpoint covered 7,840.813 seconds, 1,570 requests and 785 business keys.
The cumulative p99 time to confirm a cycle was 0.516 seconds.

A database snapshot approximately 2 hours and 12 minutes after startup
counted 794 keys, 794 distinct completed runs, 794 completed tasks, 794
success logs and zero queued deliveries. The dedicated worker was then
stopped manually. The monitor detected its exit and returned code 1.
The snapshot covers nine more keys than the latency sample.

A separate 35-second smoke test completed normally with 26 requests,
13 distinct keys and an empty queue. Its elapsed time is independent of
the interrupted run.

## Independent fault drills

Run these against the same binary in separate disposable databases.

```sh
python scripts/test_delivery_recovery.py target/debug/rustflow
python scripts/test_scheduler_failover.py target/debug/rustflow
python scripts/test_archive.py target/debug/rustflow
```

The first exercises Redis refusal, interrupted acknowledgements, database
restart, dual replicas and a paused JetStream broker. The second kills
one scheduler, checks the work split and verifies takeover and replacement.
The third checks archival cutoff, non-overwrite behavior and log retention.
These tests are independent of the soak. The endurance workload uses one
host and a low request rate. It cannot establish peak capacity, a
multi-node failover guarantee or a production availability target.
