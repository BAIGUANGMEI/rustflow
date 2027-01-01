//! End-to-end throughput and latency percentile benchmark CLI for `rustflow`.

use std::collections::HashSet;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use futures_util::StreamExt;
use rustflow_core::{
    AcquireLeaseOutcome, AcquireLeaseRequest, ApplyFlowRunState, CreateFlowRun, Event, EventId,
    Result, RunState, RustflowError, UpsertConcurrencyLimit, UpsertFlow, UpsertWorkPool, now_utc,
};
use rustflow_events::EventIngestor;
use rustflow_messaging::{EventBroker, InMemoryBroker};
use rustflow_sdk_rust::{ClientConfig, FlowOptions, FlowRunner, RustflowClient, TaskOptions};
use rustflow_server::ServerState;
use rustflow_storage::{Lane, PostgresStorage, SqliteStorage, StorageBackend};
use serde::Serialize;
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum OutputFormat {
    Table,
    Markdown,
    Json,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum Suite {
    All,
    Scheduler,
    Burst,
    Backlog,
    Grpc,
    Events,
    Claims,
    Lifecycle,
    Leases,
}

#[derive(Parser)]
#[command(name = "rustflow-bench", about = "End-to-end benchmarks for rustflow")]
struct Cli {
    /// Operations per suite, or simultaneously due schedules for burst.
    #[arg(long, default_value_t = 200)]
    iterations: usize,

    /// Number of concurrent async workers/clients.
    #[arg(long, default_value_t = 8)]
    concurrency: usize,

    /// Select one workload or run the full suite.
    #[arg(long, value_enum, default_value_t = Suite::All)]
    suite: Suite,

    /// Empty disposable PostgreSQL database. Defaults to temporary SQLite WAL.
    #[arg(long, env = "RUSTFLOW_BENCH_POSTGRES_URL", hide_env_values = true)]
    postgres_url: Option<String>,

    /// Daily schedules in scheduler or gRPC, additional idle schedules for burst.
    #[arg(long, default_value_t = 0)]
    deployments: usize,

    /// Nonmatching enabled reactive rules for the gRPC and backlog workloads.
    #[arg(long, default_value_t = 0)]
    rules: usize,

    /// Maximum runs per successful claim. Throughput counts runs and latency samples count batches.
    #[arg(long,default_value_t=1,value_parser=clap::value_parser!(u32).range(1..=1000))]
    claim_batch: u32,

    /// Maximum PostgreSQL database connections or SQLite read connections.
    #[arg(long,value_parser=clap::value_parser!(u32).range(1..=1024))]
    pool_size: Option<u32>,

    /// Output format (`table`, `markdown`, or `json`).
    #[arg(long, value_enum, default_value_t = OutputFormat::Markdown)]
    format: OutputFormat,
}

#[derive(Clone, Debug, Serialize)]
struct BenchResult {
    suite: String,
    backend: String,
    ops: usize,
    concurrency: usize,
    elapsed_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    drained_ms: Option<f64>,
    ops_per_sec: f64,
    latency_samples: usize,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn summarize(
    suite: &str,
    backend: &str,
    ops: usize,
    concurrency: usize,
    elapsed: Duration,
    mut latencies_ms: Vec<f64>,
) -> BenchResult {
    latencies_ms.sort_by(f64::total_cmp);
    let elapsed_ms = elapsed.as_secs_f64() * 1_000.0;
    let ops_per_sec = if elapsed.as_secs_f64() > 0.0 {
        ops as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };
    BenchResult {
        suite: suite.to_string(),
        backend: backend.to_string(),
        ops,
        concurrency,
        elapsed_ms,
        drained_ms: None,
        ops_per_sec,
        latency_samples: latencies_ms.len(),
        p50_ms: percentile(&latencies_ms, 0.50),
        p95_ms: percentile(&latencies_ms, 0.95),
        p99_ms: percentile(&latencies_ms, 0.99),
    }
}

async fn bench_flow_run_lifecycle(
    storage: Arc<dyn StorageBackend>,
    iterations: usize,
    concurrency: usize,
) -> Result<BenchResult> {
    let flow = storage
        .flows()
        .upsert_flow(UpsertFlow::new("bench", "lifecycle"))
        .await?;
    let next_idx = Arc::new(AtomicUsize::new(0));
    let latencies = Arc::new(Mutex::new(Vec::with_capacity(iterations)));
    let start = Instant::now();
    let mut set = JoinSet::new();

    for _ in 0..concurrency.max(1) {
        let storage = storage.clone();
        let next_idx = next_idx.clone();
        let latencies = latencies.clone();
        let flow_id = flow.id;
        set.spawn(async move {
            loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= iterations {
                    break;
                }
                let t0 = Instant::now();
                let run = storage
                    .flow_runs()
                    .create_flow_run(CreateFlowRun::new(
                        flow_id,
                        format!("life-{i}"),
                        RunState::scheduled(Some(now_utc())),
                    ))
                    .await?;
                let run = storage
                    .flow_runs()
                    .apply_flow_run_state(ApplyFlowRunState {
                        flow_run_id: run.id,
                        expected_version: run.version,
                        state: RunState::pending(),
                        reason: None,
                    })
                    .await?;
                let run = storage
                    .flow_runs()
                    .apply_flow_run_state(ApplyFlowRunState {
                        flow_run_id: run.id,
                        expected_version: run.version,
                        state: RunState::running(),
                        reason: None,
                    })
                    .await?;
                let _ = storage
                    .flow_runs()
                    .apply_flow_run_state(ApplyFlowRunState {
                        flow_run_id: run.id,
                        expected_version: run.version,
                        state: RunState::completed(),
                        reason: None,
                    })
                    .await?;
                latencies
                    .lock()
                    .await
                    .push(t0.elapsed().as_secs_f64() * 1_000.0);
            }
            Ok::<_, RustflowError>(())
        });
    }

    while let Some(res) = set.join_next().await {
        res.map_err(|err| RustflowError::Internal(err.to_string()))??;
    }

    let elapsed = start.elapsed();
    let samples = std::mem::take(&mut *latencies.lock().await);
    Ok(summarize(
        "flow_run_lifecycle",
        storage.backend_name(),
        iterations,
        concurrency,
        elapsed,
        samples,
    ))
}

async fn bench_work_claiming_contention(
    claim_batch: u32,
    storage: Arc<dyn StorageBackend>,
    iterations: usize,
    concurrency: usize,
) -> Result<BenchResult> {
    let flow = storage
        .flows()
        .upsert_flow(UpsertFlow::new("bench", "claim"))
        .await?;
    let pool = storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new(
            format!("bench-pool-{}", Uuid::now_v7().simple()),
            "process",
        ))
        .await?;
    let seed_now = now_utc();
    for i in 0..iterations {
        let mut cmd = CreateFlowRun::new(
            flow.id,
            format!("claim-{i}"),
            RunState::scheduled(Some(seed_now - chrono::Duration::seconds(1))),
        );
        cmd.work_pool_id = Some(pool.id);
        storage.flow_runs().create_flow_run(cmd).await?;
    }

    let claimed_ids = Arc::new(Mutex::new(HashSet::with_capacity(iterations)));
    let latencies = Arc::new(Mutex::new(Vec::with_capacity(iterations)));
    let start = Instant::now();
    let mut set = JoinSet::new();

    for _ in 0..concurrency.max(1) {
        let storage = storage.clone();
        let claimed_ids = claimed_ids.clone();
        let latencies = latencies.clone();
        let pool_id = pool.id;
        set.spawn(async move {
            loop {
                let t0 = Instant::now();
                let batch = storage
                    .flow_runs()
                    .claim_pending_flow_runs(pool_id, claim_batch, now_utc())
                    .await?;
                if batch.is_empty() {
                    break;
                }
                let dt_ms = t0.elapsed().as_secs_f64() * 1_000.0;
                latencies.lock().await.push(dt_ms);
                let mut seen = claimed_ids.lock().await;
                for run in batch {
                    if !seen.insert(run.id) {
                        return Err(RustflowError::Internal(format!(
                            "duplicate work claim detected for flow_run {}",
                            run.id
                        )));
                    }
                }
            }
            Ok::<_, RustflowError>(())
        });
    }

    while let Some(res) = set.join_next().await {
        res.map_err(|err| RustflowError::Internal(err.to_string()))??;
    }

    let elapsed = start.elapsed();
    let total_claimed = claimed_ids.lock().await.len();
    if total_claimed != iterations {
        return Err(RustflowError::Internal(format!(
            "expected {iterations} claimed runs, got {total_claimed}"
        )));
    }
    let samples = std::mem::take(&mut *latencies.lock().await);
    Ok(summarize(
        "work_claiming_contention",
        storage.backend_name(),
        iterations,
        concurrency,
        elapsed,
        samples,
    ))
}

async fn bench_concurrency_lease_contention(
    storage: Arc<dyn StorageBackend>,
    iterations: usize,
    concurrency: usize,
) -> Result<BenchResult> {
    let tag = format!("bench-limit-{}", Uuid::now_v7().simple());
    let max_slots = 4i64;
    storage
        .leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit::new(&tag, max_slots))
        .await?;

    let active = Arc::new(AtomicUsize::new(0));
    let next_idx = Arc::new(AtomicUsize::new(0));
    let latencies = Arc::new(Mutex::new(Vec::with_capacity(iterations)));
    let start = Instant::now();
    let mut set = JoinSet::new();

    for w in 0..concurrency.max(1) {
        let storage = storage.clone();
        let tag = tag.clone();
        let active = active.clone();
        let next_idx = next_idx.clone();
        let latencies = latencies.clone();
        set.spawn(async move {
            loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= iterations {
                    break;
                }
                let t0 = Instant::now();
                let outcome = storage
                    .leases()
                    .acquire_lease(
                        AcquireLeaseRequest {
                            tag: tag.clone(),
                            holder_id: format!("w-{w}-{i}"),
                            slots: 1,
                            ttl_ms: 10_000,
                        },
                        now_utc(),
                    )
                    .await?;
                if let AcquireLeaseOutcome::Acquired(lease) = outcome {
                    let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                    if cur as i64 > max_slots {
                        return Err(RustflowError::Internal(format!(
                            "concurrency limit breached: {cur} > {max_slots}"
                        )));
                    }
                    active.fetch_sub(1, Ordering::SeqCst);
                    storage.leases().release_lease(lease.id).await?;
                }
                latencies
                    .lock()
                    .await
                    .push(t0.elapsed().as_secs_f64() * 1_000.0);
            }
            Ok::<_, RustflowError>(())
        });
    }

    while let Some(res) = set.join_next().await {
        res.map_err(|err| RustflowError::Internal(err.to_string()))??;
    }

    let elapsed = start.elapsed();
    let samples = std::mem::take(&mut *latencies.lock().await);
    Ok(summarize(
        "concurrency_lease_contention",
        storage.backend_name(),
        iterations,
        concurrency,
        elapsed,
        samples,
    ))
}

async fn bench_event_ingest_and_fanout(
    storage: Arc<dyn StorageBackend>,
    iterations: usize,
) -> Result<BenchResult> {
    let broker = Arc::new(InMemoryBroker::new((iterations * 2).max(128)));
    let ingestor = EventIngestor::new(storage.clone(), broker.clone());
    let mut sub = broker.subscribe().await?;
    let recv_task = tokio::spawn(async move {
        let mut received = HashSet::with_capacity(iterations);
        while received.len() < iterations {
            let Some(event) = sub.next().await else { break };
            if event.name == "rustflow.bench.event" {
                received.insert(event.id);
            }
        }
        received
    });

    let batch_size = 10usize;
    let mut latencies = Vec::new();
    let mut remaining = iterations;
    let mut expected = HashSet::with_capacity(iterations);
    let start = Instant::now();

    while remaining > 0 {
        let count = remaining.min(batch_size);
        let now = now_utc();
        let events: Vec<Event> = (0..count)
            .map(|i| Event {
                id: EventId::new(),
                name: "rustflow.bench.event".to_string(),
                resource_id: format!("res-{remaining}-{i}"),
                resource_kind: "bench".to_string(),
                payload: json!({ "idx": i }),
                occurred_at: now,
                received_at: now,
            })
            .collect();
        expected.extend(events.iter().map(|e| e.id));
        let t0 = Instant::now();
        let accepted = ingestor.ingest_batch(events).await?;
        while ingestor.dispatch_batch().await? == 32 {}
        latencies.push(t0.elapsed().as_secs_f64() * 1_000.0);
        if accepted != count as u64 {
            return Err(RustflowError::Internal(format!(
                "expected {count} events accepted, got {accepted}"
            )));
        }
        remaining -= count;
    }

    let received = tokio::time::timeout(Duration::from_secs(10), recv_task)
        .await
        .map_err(|_| RustflowError::Internal("event subscriber fanout timed out".to_string()))?
        .map_err(|err| RustflowError::Internal(err.to_string()))?;
    if received != expected {
        return Err(RustflowError::Internal(format!(
            "expected {iterations} matching fanout events, got {} distinct IDs",
            received.len()
        )));
    }

    let elapsed = start.elapsed();
    Ok(summarize(
        "event_ingest_and_fanout",
        storage.backend_name(),
        iterations,
        1,
        elapsed,
        latencies,
    ))
}

async fn drain(storage: &dyn StorageBackend) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(180), async {
        loop {
            let mut pending = 0;
            for lane in [Lane::Evaluate, Lane::Action, Lane::Publish] {
                let depth = storage.events().queue_depth(lane).await?;
                if depth.dead > 0 {
                    return Err(RustflowError::Internal(format!(
                        "{} has {} dead letters",
                        lane.name(),
                        depth.dead
                    )));
                }
                pending += depth.pending;
            }
            if pending == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| RustflowError::Internal("background delivery did not drain in 180s".into()))?
}

async fn bench_grpc_end_to_end(
    storage: Arc<dyn StorageBackend>,
    iterations: usize,
    concurrency: usize,
) -> Result<BenchResult> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|err| RustflowError::Internal(format!("bind bench server failed: {err}")))?;
    let addr = listener
        .local_addr()
        .map_err(|err| RustflowError::Internal(format!("local_addr failed: {err}")))?;
    let shutdown = CancellationToken::new();
    let state = ServerState::new(storage.clone());
    let _shutdown_guard = shutdown.clone().drop_guard();
    let server_shutdown = shutdown.clone();
    let server_task = tokio::spawn(rustflow_server::serve(listener, state, server_shutdown));

    let endpoint = format!("http://{addr}");
    let mut cfg = ClientConfig::new(endpoint);
    cfg.log_flush_interval = Duration::from_millis(50);
    let client = RustflowClient::connect(cfg).await?;

    let next_idx = Arc::new(AtomicUsize::new(0));
    let latencies = Arc::new(Mutex::new(Vec::with_capacity(iterations)));
    let start = Instant::now();
    let mut set = JoinSet::new();

    for _ in 0..concurrency.max(1) {
        let client = client.clone();
        let next_idx = next_idx.clone();
        let latencies = latencies.clone();
        set.spawn(async move {
            loop {
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= iterations {
                    break;
                }
                let t0 = Instant::now();
                let opts = FlowOptions::new("bench", "grpc-e2e").with_run_name(format!("run-{i}"));
                let _ = FlowRunner::run(&client, opts, move |ctx| async move {
                    ctx.log_info("bench flow start");
                    let _ = ctx
                        .run_task(TaskOptions::new("step-1"), |tctx| async move {
                            tctx.log_info("step 1");
                            Ok::<_, String>(1u32)
                        })
                        .await?;
                    let _ = ctx
                        .run_task(TaskOptions::new("step-2"), |tctx| async move {
                            tctx.log_info("step 2");
                            Ok::<_, String>(2u32)
                        })
                        .await?;
                    Ok(())
                })
                .await
                .map_err(|err| RustflowError::Internal(format!("grpc flow failed: {err}")))?;
                latencies
                    .lock()
                    .await
                    .push(t0.elapsed().as_secs_f64() * 1_000.0);
            }
            Ok::<_, RustflowError>(())
        });
    }

    while let Some(res) = set.join_next().await {
        res.map_err(|err| RustflowError::Internal(err.to_string()))??;
    }

    let elapsed = start.elapsed();
    drain(storage.as_ref()).await?;
    let drained = start.elapsed();
    shutdown.cancel();
    drop(client);
    server_task
        .await
        .map_err(|e| RustflowError::Internal(e.to_string()))??;

    let samples = std::mem::take(&mut *latencies.lock().await);
    let mut result = summarize(
        "grpc_end_to_end",
        storage.backend_name(),
        iterations,
        concurrency,
        elapsed,
        samples,
    );
    result.drained_ms = Some(drained.as_secs_f64() * 1000.);
    Ok(result)
}

async fn seed_schedules(
    storage: &dyn StorageBackend,
    n: usize,
) -> Result<chrono::DateTime<chrono::Utc>> {
    use rustflow_core::{Schedule, UpsertDeployment};
    let flow = storage
        .flows()
        .upsert_flow(UpsertFlow::new("bench", "scheduler"))
        .await?;
    let anchor = now_utc() + chrono::Duration::hours(12);
    for i in 0..n {
        storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                schedule: Some(Schedule::Interval {
                    seconds: 86400,
                    anchor_time: Some(anchor),
                }),
                ..UpsertDeployment::new(flow.id, format!("idle-{i}"))
            })
            .await?;
    }
    Ok(anchor)
}

async fn scheduler_benchmark(
    storage: Arc<dyn StorageBackend>,
    n: usize,
    ticks: usize,
) -> Result<Vec<BenchResult>> {
    use rustflow_core::{Schedule, UpsertDeployment};
    use rustflow_services::{SchedulerConfig, SchedulerService};
    if n == 0 || ticks > 8000 {
        return Err(RustflowError::InvalidInput(
            "scheduler needs --deployments >= 1 and at most 8000 ticks".into(),
        ));
    }
    let anchor = seed_schedules(storage.as_ref(), n).await?;
    let now = anchor - chrono::Duration::hours(11);
    let service = SchedulerService::new(storage.clone(), SchedulerConfig::default());
    let t = Instant::now();
    let cold = service.tick(now).await?;
    let cold_time = t.elapsed();
    if cold.deployments_evaluated != n || cold.runs_created != 0 {
        return Err(RustflowError::Internal(
            "unexpected cold scheduler count".into(),
        ));
    }
    let mut samples = Vec::with_capacity(ticks);
    let start = Instant::now();
    for i in 1..=ticks {
        let t = Instant::now();
        let pass = service
            .tick(now + chrono::Duration::seconds(i as i64 * 4))
            .await?;
        samples.push(t.elapsed().as_secs_f64() * 1e3);
        if pass.runs_created != 0 {
            return Err(RustflowError::Internal("early schedule".into()));
        }
    }
    let elapsed = start.elapsed();
    // A change after a long idle period must be visible immediately, exactly once.
    let after = now + chrono::Duration::seconds(ticks as i64 * 4 + 1);
    let f = storage
        .flows()
        .upsert_flow(UpsertFlow::new("bench", "sentinel"))
        .await?;
    storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            schedule: Some(Schedule::Interval {
                seconds: 86400,
                anchor_time: Some(after + chrono::Duration::seconds(1)),
            }),
            ..UpsertDeployment::new(f.id, "sentinel")
        })
        .await?;
    if service.tick(after).await?.runs_created != 1 || service.tick(after).await?.runs_created != 0
    {
        return Err(RustflowError::Internal(
            "missed or duplicate sentinel run".into(),
        ));
    }
    let backend = storage.backend_name();
    Ok(vec![
        summarize(
            "scheduler_cold",
            backend,
            1,
            1,
            cold_time,
            vec![cold_time.as_secs_f64() * 1e3],
        ),
        summarize("scheduler_idle", backend, ticks, 1, elapsed, samples),
    ])
}

async fn seed_rules(storage: &dyn StorageBackend, n: usize) -> Result<()> {
    use rustflow_core::{ActionSpec, TriggerSpec, UpsertAutomation};
    for i in 0..n {
        storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: format!("rule-{i}"),
                enabled: true,
                trigger: TriggerSpec::Reactive {
                    event_name_prefix: format!("bench.unrelated.{i}."),
                    resource_kind: None,
                    resource_id: None,
                    threshold: 1,
                    within_ms: 60000,
                    group_by_resource: false,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "info".into(),
                    message: "unexpected match".into(),
                }],
            })
            .await?;
    }
    Ok(())
}

/// A clock jump brings a known subset of schedules due at the same instant.
/// The warm pass, seed writes and repeated idempotence check are untimed.
async fn scheduler_burst(
    storage: Arc<dyn StorageBackend>,
    idle: usize,
    due: usize,
) -> Result<BenchResult> {
    use rustflow_core::{Schedule, UpsertDeployment};
    use rustflow_services::{SchedulerConfig, SchedulerService};
    let anchor = seed_schedules(storage.as_ref(), idle).await? - chrono::Duration::hours(6);
    let flow = storage
        .flows()
        .upsert_flow(UpsertFlow::new("bench", "burst"))
        .await?;
    let mut keys = Vec::with_capacity(due);
    for index in 0..due {
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                schedule: Some(Schedule::Interval {
                    seconds: 86400,
                    anchor_time: Some(anchor),
                }),
                ..UpsertDeployment::new(flow.id, format!("burst-{index}"))
            })
            .await?;
        keys.push(format!("schedule:{}:{}", dep.id, anchor.timestamp_micros()));
    }
    let scheduler = SchedulerService::new(storage.clone(), SchedulerConfig::default());
    let warm = scheduler
        .tick(anchor - chrono::Duration::seconds(120))
        .await?;
    if warm.deployments_evaluated != due + idle || warm.runs_created != 0 {
        return Err(RustflowError::Internal(
            "unexpected scheduler warm-up".into(),
        ));
    }
    let start = Instant::now();
    let fired = scheduler.tick(anchor).await?;
    let elapsed = start.elapsed();
    if fired.deployments_evaluated != due
        || fired.runs_created != due
        || storage
            .flow_runs()
            .list_existing_idempotency_keys(&keys)
            .await?
            .len()
            != due
        || scheduler.tick(anchor).await?.runs_created != 0
    {
        return Err(RustflowError::Internal(format!(
            "unexpected burst result for {due} schedules: {fired:?}"
        )));
    }
    Ok(summarize(
        "scheduler_burst",
        storage.backend_name(),
        due,
        1,
        elapsed,
        vec![elapsed.as_secs_f64() * 1000.],
    ))
}

/// Preload the outbox and inbox before starting consumers. Verify every ID
/// through live fanout and check both queues for stalled or quarantined work.
async fn backlog_benchmark(storage: Arc<dyn StorageBackend>, n: usize) -> Result<BenchResult> {
    let broker = Arc::new(InMemoryBroker::new(n.max(128)));
    let mut stream = broker.subscribe().await?;
    let state = ServerState::new(storage.clone()).with_broker(broker);
    let mut expected = HashSet::with_capacity(n);
    for start in (0..n).step_by(512) {
        let now = now_utc();
        let rows: Vec<_> = (start..(start + 512).min(n))
            .map(|i| Event {
                id: EventId::new(),
                name: "bench.backlog".into(),
                resource_kind: "bench".into(),
                resource_id: i.to_string(),
                payload: json!({"row":i}),
                occurred_at: now,
                received_at: now,
            })
            .collect();
        expected.extend(rows.iter().map(|event| event.id));
        storage.events().insert_events_batch(&rows).await?;
    }
    for lane in [Lane::Publish, Lane::Evaluate] {
        let depth = storage.events().queue_depth(lane).await?;
        if depth.pending as usize != n || depth.dead != 0 {
            return Err(RustflowError::Internal("unexpected initial backlog".into()));
        }
    }
    let shutdown = CancellationToken::new();
    let _guard = shutdown.clone().drop_guard();
    let start = Instant::now();
    let handle = tokio::spawn(rustflow_server::run_background_only(
        state,
        shutdown.clone(),
    ));
    let mut latency = Vec::with_capacity(n);
    tokio::time::timeout(Duration::from_secs(180), async {
        while !expected.is_empty() {
            let event = stream
                .next()
                .await
                .ok_or_else(|| RustflowError::Internal("fanout stopped".into()))?;
            if !expected.remove(&event.id) {
                return Err(RustflowError::Internal("unexpected fanout ID".into()));
            }
            latency.push(start.elapsed().as_secs_f64() * 1000.);
        }
        Ok::<_, RustflowError>(())
    })
    .await
    .map_err(|_| RustflowError::Internal("backlog fanout timed out".into()))??;
    drain(storage.as_ref()).await?;
    let elapsed = start.elapsed();
    shutdown.cancel();
    handle
        .await
        .map_err(|e| RustflowError::Internal(e.to_string()))??;
    Ok(summarize(
        "backlog_drain",
        storage.backend_name(),
        n,
        1,
        elapsed,
        latency,
    ))
}

async fn run_benchmarks(
    storage: Arc<dyn StorageBackend>,
    iterations: usize,
    concurrency: usize,
    suite: Suite,
    claim_batch: u32,
) -> Result<Vec<BenchResult>> {
    let mut results = vec![];
    let selected = |s| suite == Suite::All || suite == s;
    // Only run background consumers against a clean database. Don't mix
    // leftover lifecycle events into the standalone fanout measurement.
    if selected(Suite::Grpc) {
        results.push(bench_grpc_end_to_end(storage.clone(), iterations, concurrency).await?);
    }
    if selected(Suite::Events) {
        results.push(bench_event_ingest_and_fanout(storage.clone(), iterations).await?);
    }
    if selected(Suite::Lifecycle) {
        results.push(bench_flow_run_lifecycle(storage.clone(), iterations, concurrency).await?);
    }
    if selected(Suite::Claims) {
        results.push(
            bench_work_claiming_contention(claim_batch, storage.clone(), iterations, concurrency)
                .await?,
        );
    }
    if selected(Suite::Leases) {
        results.push(bench_concurrency_lease_contention(storage, iterations, concurrency).await?);
    }
    Ok(results)
}

fn render_results(results: &[BenchResult], format: OutputFormat) -> String {
    match format {
        OutputFormat::Json => serde_json::to_string_pretty(results).unwrap_or_default(),
        OutputFormat::Markdown => {
            let mut out = String::from(
                "| Suite | Backend | Ops | Conc | Elapsed (ms) | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) |\n| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n",
            );
            for r in results {
                out.push_str(&format!(
                    "| `{}` | `{}` | {} | {} | {:.1} | {:.1} | {:.2} | {:.2} | {:.2} |\n",
                    r.suite,
                    r.backend,
                    r.ops,
                    r.concurrency,
                    r.elapsed_ms,
                    r.ops_per_sec,
                    r.p50_ms,
                    r.p95_ms,
                    r.p99_ms
                ));
            }
            if let Some(elapsed) = results.iter().find_map(|r| r.drained_ms) {
                out.push_str(&format!(
                    "\nElapsed through background delivery drain (gRPC) {elapsed:.2} ms\n"
                ));
            }
            out
        }
        OutputFormat::Table => {
            let mut out = format!(
                "{:<30} {:<10} {:>6} {:>5} {:>10} {:>10} {:>8} {:>8} {:>8}\n",
                "SUITE",
                "BACKEND",
                "OPS",
                "CONC",
                "ELAPSED_MS",
                "OPS/S",
                "P50_MS",
                "P95_MS",
                "P99_MS"
            );
            for r in results {
                out.push_str(&format!(
                    "{:<30} {:<10} {:>6} {:>5} {:>10.1} {:>10.1} {:>8.2} {:>8.2} {:>8.2}\n",
                    r.suite,
                    r.backend,
                    r.ops,
                    r.concurrency,
                    r.elapsed_ms,
                    r.ops_per_sec,
                    r.p50_ms,
                    r.p95_ms,
                    r.p99_ms
                ));
            }
            if let Some(elapsed) = results.iter().find_map(|r| r.drained_ms) {
                out.push_str(&format!(
                    "\nElapsed through background delivery drain (gRPC) {elapsed:.2} ms\n"
                ));
            }
            out
        }
    }
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    if cli.iterations == 0 || cli.concurrency == 0 {
        return Err(RustflowError::InvalidInput(
            "--iterations and --concurrency must be >= 1".to_string(),
        ));
    }

    let _temp_dir: Option<TempDir>;
    let storage: Arc<dyn StorageBackend> = if let Some(ref pg_url) = cli.postgres_url {
        _temp_dir = None;
        // Running background services against an existing database could
        // dispatch real user workloads. Check before applying any migrations.
        let pool = sqlx::PgPool::connect(pg_url)
            .await
            .map_err(|e| RustflowError::Database(e.to_string()))?;
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname NOT IN ('pg_catalog','information_schema'))")
            .fetch_one(&pool).await.map_err(|e|RustflowError::Database(e.to_string()))?;
        pool.close().await;
        if used {
            return Err(RustflowError::InvalidInput(
                "benchmark requires an empty disposable PostgreSQL database".into(),
            ));
        }
        let size = cli.pool_size.unwrap_or(16);
        Arc::new(PostgresStorage::connect(pg_url, size, 2.min(size), 10, true).await?)
    } else {
        let dir = TempDir::new()
            .map_err(|err| RustflowError::Internal(format!("tempdir failed: {err}")))?;
        let path = dir.path().join("rustflow_bench.db");
        let s =
            Arc::new(SqliteStorage::connect(&path, cli.pool_size.unwrap_or(4), 5_000, true).await?);
        _temp_dir = Some(dir);
        s
    };

    let results = if cli.suite == Suite::Burst {
        if cli.rules != 0 {
            return Err(RustflowError::InvalidInput(
                "--rules requires grpc, all or backlog".into(),
            ));
        }
        vec![scheduler_burst(storage, cli.deployments, cli.iterations).await?]
    } else if cli.suite == Suite::Backlog {
        if cli.deployments != 0 {
            return Err(RustflowError::InvalidInput(
                "backlog cannot seed deployments".into(),
            ));
        }
        seed_rules(storage.as_ref(), cli.rules).await?;
        vec![backlog_benchmark(storage, cli.iterations).await?]
    } else if cli.suite == Suite::Scheduler {
        if cli.rules != 0 {
            return Err(RustflowError::InvalidInput(
                "--rules requires grpc or all".into(),
            ));
        }
        scheduler_benchmark(storage, cli.deployments, cli.iterations).await?
    } else {
        if (cli.rules != 0 || cli.deployments != 0)
            && !matches!(cli.suite, Suite::Grpc | Suite::All)
        {
            return Err(RustflowError::InvalidInput(
                "background fixtures require grpc or all".into(),
            ));
        }
        seed_rules(storage.as_ref(), cli.rules).await?;
        if cli.deployments > 0 {
            seed_schedules(storage.as_ref(), cli.deployments).await?;
        }
        run_benchmarks(
            storage,
            cli.iterations,
            cli.concurrency,
            cli.suite,
            cli.claim_batch,
        )
        .await?
    };
    print!("{}", render_results(&results, cli.format));
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_handles_empty_and_sorted_samples() {
        assert_eq!(percentile(&[], 0.95), 0.0);
        let samples = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        assert_eq!(percentile(&samples, 0.50), 3.0);
        assert_eq!(percentile(&samples, 0.95), 5.0);
        assert_eq!(percentile(&samples, 0.99), 5.0);
    }

    #[tokio::test]
    async fn scheduler_checks_each_due_key_and_ignores_idle_deployments() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
        let result = scheduler_burst(storage, 37, 8).await.unwrap();
        assert_eq!(result.ops, 8);
        assert_eq!(result.latency_samples, 1);
    }

    #[tokio::test]
    async fn verify_multiple_backlog_pages() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
        let result = backlog_benchmark(storage, 67).await.unwrap();
        assert_eq!(result.latency_samples, 67);
    }

    #[tokio::test]
    async fn scheduler_checks_new_work_after_idle_ticks() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let results = scheduler_benchmark(storage, 8, 3).await.unwrap();
        assert_eq!(results[1].ops, 3);
    }

    #[tokio::test]
    async fn run_all_benchmarks_smoke_sqlite_wal() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("bench_smoke.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );
        seed_rules(storage.as_ref(), 3).await.unwrap();
        let results = run_benchmarks(storage, 10, 2, Suite::All, 4)
            .await
            .expect("benchmarks complete");
        assert_eq!(results.len(), 5);
        assert_eq!(
            results
                .iter()
                .find(|r| r.suite == "work_claiming_contention")
                .unwrap()
                .latency_samples,
            3
        );
        assert!(results[0].drained_ms.unwrap() >= results[0].elapsed_ms);
        for res in &results {
            assert_eq!(res.ops, 10);
            assert!(res.ops_per_sec > 0.0);
        }
        let md = render_results(&results, OutputFormat::Markdown);
        assert!(md.contains("flow_run_lifecycle"));
        assert!(md.contains("grpc_end_to_end"));
    }
}
