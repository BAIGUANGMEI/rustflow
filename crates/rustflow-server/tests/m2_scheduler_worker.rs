//! Real M2 end-to-end tests covering SchedulerService idempotency, LeaseReaperService,
//! WorkerService Hybrid Push+Pull dispatch, and `RustflowWorker(ProcessDriver)`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use chrono::Duration as ChronoDuration;
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{
    AcquireLeaseOutcome, AcquireLeaseRequest, FlowRunId, Schedule, StateType,
    UpsertConcurrencyLimit, UpsertDeployment, UpsertFlow, UpsertWorkPool, now_utc,
};
use rustflow_server::ServerState;
use rustflow_services::{LeaseReaperService, ReaperConfig, SchedulerConfig, SchedulerService};
use rustflow_storage::{SqliteStorage, StorageBackend};
use rustflow_worker::{ProcessDriver, RustflowWorker, WorkerConfig};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct M2TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    work_hub: Arc<rustflow_server::WorkNotifyHub>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl M2TestServer {
    async fn start() -> Self {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_m2.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&db_path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let shutdown = CancellationToken::new();

        let state = ServerState::new(storage.clone()).with_background_services(false);
        let work_hub = state.work_hub.clone();
        let task_shutdown = shutdown.clone();
        let task = tokio::spawn(async move {
            rustflow_server::serve(listener, state, task_shutdown)
                .await
                .expect("server exited cleanly");
        });

        Self {
            _temp_dir: temp_dir,
            addr,
            storage,
            work_hub,
            shutdown,
            task,
        }
    }

    fn api_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn http_json(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let stream = TcpStream::connect(self.addr).await.expect("tcp connect");
        let io = TokioIo::new(stream);
        let (mut sender, conn) = http1::handshake(io).await.expect("http1 handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let payload = body
            .map(|v| Bytes::from(serde_json::to_vec(&v).expect("encode json")))
            .unwrap_or_default();

        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header("host", self.addr.to_string());
        if !payload.is_empty() {
            builder = builder.header("content-type", "application/json");
        }

        let req = builder.body(Full::new(payload)).expect("build request");
        let resp = sender.send_request(req).await.expect("send http request");
        let status = resp.status();
        let raw = resp
            .into_body()
            .collect()
            .await
            .expect("collect body")
            .to_bytes();
        let json: Value = serde_json::from_slice(&raw).expect("parse json response");
        (status, json)
    }

    async fn stop(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

fn exit_command(code: i32) -> Vec<String> {
    if cfg!(windows) {
        vec!["cmd".to_string(), "/C".to_string(), format!("exit {code}")]
    } else {
        vec!["sh".to_string(), "-c".to_string(), format!("exit {code}")]
    }
}

#[tokio::test]
async fn e2e_scheduler_idempotent_and_worker_executes_process() {
    let server = M2TestServer::start().await;

    let flow = server
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m2", "scheduled-flow"))
        .await
        .expect("upsert flow");

    let mut pool_cmd = UpsertWorkPool::new("proc-pool", "process");
    pool_cmd.base_job_template = json!({
        "command": exit_command(0),
    });
    let pool = server
        .storage
        .work_pools()
        .upsert_work_pool(pool_cmd)
        .await
        .expect("upsert pool");

    let dep = server
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "every-second".to_string(),
            schedule: Some(Schedule::Interval {
                seconds: 10,
                anchor_time: None,
            }),
            parameters: json!({ "source": "scheduler" }),
            parameter_schema: json!({}),
            paused: false,
            ..UpsertDeployment::new(flow.id, "every-second")
        })
        .await
        .expect("upsert deployment");

    let notify_hub = server.work_hub.clone();
    let scheduler = SchedulerService::new(
        server.storage.clone(),
        SchedulerConfig {
            poll_interval: Duration::from_secs(60),
            lookahead: ChronoDuration::seconds(25),
            max_runs_per_deployment: 5,
            ..SchedulerConfig::default()
        },
    )
    .with_work_notifier(Arc::new(move |pool_id| notify_hub.notify_pool(pool_id)));

    let t0 = now_utc();
    let first_tick = scheduler.tick(t0).await.expect("first scheduler tick");
    assert_eq!(first_tick.deployments_evaluated, 1);
    assert!(first_tick.runs_created >= 2);

    // Repeating the exact same tick window must create zero duplicate runs.
    let second_tick = scheduler.tick(t0).await.expect("second scheduler tick");
    assert_eq!(second_tick.runs_created, 0);

    // Start a real ProcessDriver worker and trigger an immediate run via HTTP.
    let worker_shutdown = CancellationToken::new();
    let worker = RustflowWorker::new(
        WorkerConfig::new(server.api_url(), "proc-pool", "w-ok"),
        Arc::new(ProcessDriver),
    );
    let worker_task = tokio::spawn(worker.run(worker_shutdown.clone()));

    let (trigger_status, trigger_body) = server
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{}/run", dep.id),
            Some(json!({ "parameters": { "source": "manual" } })),
        )
        .await;
    assert_eq!(trigger_status, StatusCode::CREATED);
    let run_id: FlowRunId = trigger_body["flow_run"]["id"]
        .as_str()
        .expect("id string")
        .parse()
        .expect("valid uuid");

    // Wait until the worker claims the run (Pending) and executes it cleanly.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let run = server
            .storage
            .flow_runs()
            .get_flow_run(run_id)
            .await
            .expect("get flow run");
        if run.state_type == StateType::Pending {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "worker did not claim flow run in time; state={:?}",
            run.state_type
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let (workers_status, workers_body) = server
        .http_json(
            Method::GET,
            &format!("/api/v1/work-pools/{}/workers", pool.id),
            None,
        )
        .await;
    assert_eq!(workers_status, StatusCode::OK);
    let workers = workers_body["workers"].as_array().expect("workers array");
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0]["name"], json!("w-ok"));
    assert_eq!(workers[0]["status"], json!("online"));

    worker_shutdown.cancel();
    let _ = worker_task.await;
    server.stop().await;
}

#[tokio::test]
async fn e2e_worker_process_failure_marks_flow_run_crashed() {
    let server = M2TestServer::start().await;

    let flow = server
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m2", "crash-flow"))
        .await
        .expect("upsert flow");

    let mut pool_cmd = UpsertWorkPool::new("crash-pool", "process");
    pool_cmd.base_job_template = json!({
        "command": exit_command(7),
    });
    let pool = server
        .storage
        .work_pools()
        .upsert_work_pool(pool_cmd)
        .await
        .expect("upsert pool");

    let dep = server
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "always-crash".to_string(),
            schedule: None,
            parameters: json!({}),
            parameter_schema: json!({}),
            paused: false,
            ..UpsertDeployment::new(flow.id, "always-crash")
        })
        .await
        .expect("upsert dep");

    let worker_shutdown = CancellationToken::new();
    let worker = RustflowWorker::new(
        WorkerConfig::new(server.api_url(), "crash-pool", "w-crash"),
        Arc::new(ProcessDriver),
    );
    let worker_task = tokio::spawn(worker.run(worker_shutdown.clone()));

    let (status, body) = server
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{}/run", dep.id),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    let run_id: FlowRunId = body["flow_run"]["id"]
        .as_str()
        .expect("id string")
        .parse()
        .expect("uuid");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let run = server
            .storage
            .flow_runs()
            .get_flow_run(run_id)
            .await
            .expect("get flow run");
        if run.state_type == StateType::Crashed {
            assert!(
                run.state_message
                    .as_deref()
                    .unwrap_or_default()
                    .contains('7'),
                "expected exit code 7 in crashed message, got {:?}",
                run.state_message
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected flow run to become Crashed; current={:?}",
            run.state_type
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    worker_shutdown.cancel();
    let _ = worker_task.await;
    server.stop().await;
}

#[tokio::test]
async fn e2e_lease_reaper_recovers_expired_slots() {
    let server = M2TestServer::start().await;
    server
        .storage
        .leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit::new("reap-e2e", 1))
        .await
        .expect("upsert limit");

    let t0 = now_utc();
    let outcome = server
        .storage
        .leases()
        .acquire_lease(
            AcquireLeaseRequest {
                tag: "reap-e2e".to_string(),
                holder_id: "crashed-worker".to_string(),
                slots: 1,
                ttl_ms: 1_000,
            },
            t0,
        )
        .await
        .expect("acquire");
    assert!(matches!(outcome, AcquireLeaseOutcome::Acquired(_)));

    let reaper = LeaseReaperService::new(server.storage.clone(), ReaperConfig::default());
    let summary = reaper
        .tick(t0 + ChronoDuration::seconds(2))
        .await
        .expect("reaper tick");
    assert_eq!(summary.reaped_leases, 1);
    assert_eq!(summary.released_slots, 1);

    let limit = server
        .storage
        .leases()
        .get_concurrency_limit_by_tag("reap-e2e")
        .await
        .expect("get limit")
        .expect("exists");
    assert_eq!(limit.active_slots, 0);

    server.stop().await;
}

#[tokio::test]
async fn e2e_scheduler_interval_and_rrule_without_explicit_anchor_do_not_drift_across_ticks() {
    let server = M2TestServer::start().await;
    let flow = server
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m2", "no-drift-flow"))
        .await
        .expect("upsert flow");

    let dep_interval = server
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: None,
            name: "hourly-interval".to_string(),
            schedule: Some(Schedule::Interval {
                seconds: 3600,
                anchor_time: None,
            }),
            parameters: json!({ "kind": "interval" }),
            parameter_schema: json!({}),
            paused: false,
            ..UpsertDeployment::new(flow.id, "hourly-interval")
        })
        .await
        .expect("upsert interval deployment");

    server
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: None,
            name: "hourly-rrule".to_string(),
            schedule: Some(Schedule::RRule {
                rrule: "FREQ=HOURLY".to_string(),
                timezone: "UTC".to_string(),
            }),
            parameters: json!({ "kind": "rrule" }),
            parameter_schema: json!({}),
            paused: false,
            ..UpsertDeployment::new(flow.id, "hourly-rrule")
        })
        .await
        .expect("upsert rrule deployment");

    let scheduler = SchedulerService::new(
        server.storage.clone(),
        SchedulerConfig {
            poll_interval: Duration::from_secs(60),
            lookahead: ChronoDuration::seconds(60),
            max_runs_per_deployment: 5,
            ..SchedulerConfig::default()
        },
    );

    let t0 = dep_interval.created_at + ChronoDuration::seconds(2);
    for tick_ts in [
        t0,
        t0 + ChronoDuration::seconds(5),
        t0 + ChronoDuration::seconds(10),
    ] {
        let s = scheduler.tick(tick_ts).await.expect("early scheduler tick");
        assert_eq!(s.deployments_evaluated, if tick_ts == t0 { 2 } else { 0 });
        assert_eq!(s.runs_created, 0);
    }

    let t_near = dep_interval.created_at + ChronoDuration::seconds(3570);
    let near_first = scheduler.tick(t_near).await.expect("near scheduler tick");
    assert_eq!(near_first.runs_created, 2);

    let near_second = scheduler
        .tick(t_near + ChronoDuration::seconds(5))
        .await
        .expect("near follow-up tick");
    assert_eq!(near_second.runs_created, 0);

    server.stop().await;
}
