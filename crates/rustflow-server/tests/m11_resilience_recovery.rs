//! End-to-end resilience tests covering HTTP misfire/recovery policy persistence,
//! outage catch-up + late-run expiration + orphan requeue, and worker graceful drain.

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
    CreateFlowRun, EventFilter, FlowRunId, MisfirePolicy, Pagination, RunState, Schedule,
    StateType, UpsertDeployment, UpsertFlow, UpsertWorkPool, now_utc,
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

struct M11TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    work_hub: Arc<rustflow_server::WorkNotifyHub>,
    signals: Arc<rustflow_server::SignalHub>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl M11TestServer {
    async fn start() -> Self {
        Self::start_with(|s| s).await
    }

    async fn start_with<F>(configure: F) -> Self
    where
        F: FnOnce(ServerState) -> ServerState,
    {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_m11.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&db_path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let shutdown = CancellationToken::new();

        let state = configure(ServerState::new(storage.clone()).with_background_services(false));
        let work_hub = state.work_hub.clone();
        let signals = state.signals.clone();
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
            signals,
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

fn sleep_command(ms: u64) -> Vec<String> {
    if cfg!(windows) {
        vec![
            "powershell".to_string(),
            "-NoProfile".to_string(),
            "-Command".to_string(),
            format!("Start-Sleep -Milliseconds {ms}"),
        ]
    } else {
        let secs = (ms as f64) / 1000.0;
        vec!["sh".to_string(), "-c".to_string(), format!("sleep {secs}")]
    }
}

#[tokio::test]
async fn m11_deployment_http_roundtrips_resilience_fields_and_rejects_negative_windows() {
    let srv = M11TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m11", "http-resilience"))
        .await
        .expect("flow");

    let (status, body) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow.id.to_string(),
                "name": "policy-dep",
                "misfire_policy": "catch_up_all",
                "catchup_window_secs": 900,
                "late_run_expiration_secs": 1800,
                "paused": false
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["deployment"]["misfire_policy"], json!("catch_up_all"));
    assert_eq!(body["deployment"]["catchup_window_secs"], json!(900));
    assert_eq!(body["deployment"]["late_run_expiration_secs"], json!(1800));

    let (bad_st, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow.id.to_string(),
                "name": "bad-window",
                "catchup_window_secs": -10
            })),
        )
        .await;
    assert_eq!(bad_st, StatusCode::BAD_REQUEST);

    let (bad_exp, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow.id.to_string(),
                "name": "bad-exp",
                "late_run_expiration_secs": -1
            })),
        )
        .await;
    assert_eq!(bad_exp, StatusCode::BAD_REQUEST);

    srv.stop().await;
}

#[tokio::test]
async fn m11_outage_catchup_late_expiration_and_orphan_requeue_picked_up_by_worker() {
    let srv = M11TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m11", "outage-recovery"))
        .await
        .expect("flow");

    let mut pool_cmd = UpsertWorkPool::new("m11-recovery-pool", "process");
    pool_cmd.base_job_template = json!({ "command": sleep_command(50) });
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(pool_cmd)
        .await
        .expect("pool");

    let dep_latest = srv
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "dep-latest".to_string(),
            schedule: Some(Schedule::Interval {
                seconds: 60,
                anchor_time: None,
            }),
            misfire_policy: MisfirePolicy::CatchUpLatest,
            catchup_window_secs: Some(600),
            ..UpsertDeployment::new(flow.id, "dep-latest")
        })
        .await
        .expect("dep_latest");

    srv.storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "dep-all".to_string(),
            schedule: Some(Schedule::Interval {
                seconds: 60,
                anchor_time: None,
            }),
            misfire_policy: MisfirePolicy::CatchUpAll,
            catchup_window_secs: Some(600),
            ..UpsertDeployment::new(flow.id, "dep-all")
        })
        .await
        .expect("dep_all");

    srv.storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "dep-skip".to_string(),
            schedule: Some(Schedule::Interval {
                seconds: 60,
                anchor_time: None,
            }),
            misfire_policy: MisfirePolicy::Skip,
            catchup_window_secs: Some(600),
            ..UpsertDeployment::new(flow.id, "dep-skip")
        })
        .await
        .expect("dep_skip");

    // Simulate a ~3m10s outage -> 3 missed points (+60, +120, +180).
    let notify_hub = srv.work_hub.clone();
    let scheduler = SchedulerService::new(
        srv.storage.clone(),
        SchedulerConfig {
            poll_interval: Duration::from_secs(60),
            lookahead: ChronoDuration::seconds(10),
            max_runs_per_deployment: 10,
            ..SchedulerConfig::default()
        },
    )
    .with_work_notifier(Arc::new(move |pid| notify_hub.notify_pool(pid)));

    let recover_at = dep_latest.created_at + ChronoDuration::seconds(190);
    let summary = scheduler.tick(recover_at).await.expect("scheduler tick");
    // dep-latest creates 1 (+180), dep-all creates 3 (+60, +120, +180), dep-skip creates 0.
    assert_eq!(summary.runs_created, 4);

    // Create an overdue scheduled run with short expiration and a stuck Pending run.
    let dep_exp = srv
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "dep-exp".to_string(),
            late_run_expiration_secs: Some(30),
            ..UpsertDeployment::new(flow.id, "dep-exp")
        })
        .await
        .expect("dep_exp");
    let now = now_utc();
    let stale_sched = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: Some(dep_exp.id),
            work_pool_id: None,
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "expired-sched".to_string(),
            initial_state: RunState::scheduled(Some(now - ChronoDuration::seconds(120))),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("stale sched");

    let stale_time = now - ChronoDuration::seconds(120);
    let dead_worker = srv
        .storage
        .workers()
        .register_worker(
            rustflow_core::RegisterWorker::new(pool.id, "w-dead-e2e"),
            stale_time,
        )
        .await
        .expect("register dead worker");

    let stuck_pending = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: None,
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "stuck-pending-e2e".to_string(),
            initial_state: RunState::scheduled(Some(stale_time)),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("stuck pending");
    let claimed = srv
        .storage
        .flow_runs()
        .claim_pending_flow_runs_for_worker(pool.id, Some(dead_worker.id), 1, stale_time)
        .await
        .expect("claim by dead worker");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, stuck_pending.id);

    let reaper_hub = srv.work_hub.clone();
    let reaper = LeaseReaperService::new(
        srv.storage.clone(),
        ReaperConfig {
            pending_timeout: ChronoDuration::seconds(30),
            ..ReaperConfig::default()
        },
    )
    .with_work_notifier(Arc::new(move |pid| reaper_hub.notify_pool(pid)));

    let reap_summary = reaper.tick(now).await.expect("reap");
    assert_eq!(reap_summary.expired_scheduled_runs, 1);
    assert_eq!(reap_summary.workers_marked_offline, 1);
    assert_eq!(reap_summary.orphan_runs_requeued, 1);
    assert_eq!(
        srv.storage
            .flow_runs()
            .get_flow_run(stale_sched.id)
            .await
            .unwrap()
            .state_type,
        StateType::Cancelled
    );
    assert_eq!(
        srv.storage
            .flow_runs()
            .get_flow_run(stuck_pending.id)
            .await
            .unwrap()
            .state_type,
        StateType::Scheduled
    );

    // Start a real worker; it must pick up and execute the requeued run (reporting process_exited).
    let worker_shutdown = CancellationToken::new();
    let worker = RustflowWorker::new(
        WorkerConfig::new(srv.api_url(), "m11-recovery-pool", "w-recover")
            .with_drain_timeout(Duration::from_secs(5)),
        Arc::new(ProcessDriver),
    );
    let worker_task = tokio::spawn(worker.run(worker_shutdown.clone()));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let events = srv
            .storage
            .events()
            .list_events(
                &EventFilter {
                    name_prefix: Some("rustflow.worker.process_exited".to_string()),
                    resource_id: Some(stuck_pending.id.to_string()),
                    ..Default::default()
                },
                Pagination::new(10, 0),
            )
            .await
            .expect("list events");
        if !events.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "worker did not execute requeued run in time"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    worker_shutdown.cancel();
    let _ = worker_task.await;
    srv.stop().await;
}

#[tokio::test]
async fn m11_worker_graceful_drain_finishes_inflight_and_skips_new_work() {
    let srv = M11TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m11", "drain-clean"))
        .await
        .expect("flow");
    let mut pool_cmd = UpsertWorkPool::new("m11-drain-pool", "process");
    pool_cmd.base_job_template = json!({ "command": sleep_command(500) });
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(pool_cmd)
        .await
        .expect("pool");

    let run1 = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: None,
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "drain-run-1".to_string(),
            initial_state: RunState::scheduled(Some(now_utc())),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("run1");

    let worker_shutdown = CancellationToken::new();
    let worker = RustflowWorker::new(
        WorkerConfig::new(srv.api_url(), "m11-drain-pool", "w-drain")
            .with_drain_timeout(Duration::from_secs(5)),
        Arc::new(ProcessDriver),
    );
    let worker_task = tokio::spawn(worker.run(worker_shutdown.clone()));

    // Wait until run1 has started executing on the worker.
    let start_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let events = srv
            .storage
            .events()
            .list_events(
                &EventFilter {
                    name_prefix: Some("rustflow.worker.process_started".to_string()),
                    resource_id: Some(run1.id.to_string()),
                    ..Default::default()
                },
                Pagination::new(5, 0),
            )
            .await
            .expect("list started");
        if !events.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < start_deadline,
            "run1 did not start in time"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Trigger graceful shutdown while run1 is running, then enqueue run2.
    worker_shutdown.cancel();
    let run2 = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: None,
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "drain-run-2".to_string(),
            initial_state: RunState::scheduled(Some(now_utc())),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("run2");
    srv.work_hub.notify_pool(pool.id);

    tokio::time::timeout(Duration::from_secs(6), worker_task)
        .await
        .expect("worker exited cleanly within drain timeout")
        .expect("worker join ok")
        .expect("worker ok");

    let exited = srv
        .storage
        .events()
        .list_events(
            &EventFilter {
                name_prefix: Some("rustflow.worker.process_exited".to_string()),
                resource_id: Some(run1.id.to_string()),
                ..Default::default()
            },
            Pagination::new(5, 0),
        )
        .await
        .expect("list exited");
    assert_eq!(
        exited.len(),
        1,
        "expected run1 to finish cleanly during drain"
    );
    assert_ne!(
        srv.storage
            .flow_runs()
            .get_flow_run(run1.id)
            .await
            .unwrap()
            .state_type,
        StateType::Crashed
    );
    assert_eq!(
        srv.storage
            .flow_runs()
            .get_flow_run(run2.id)
            .await
            .unwrap()
            .state_type,
        StateType::Scheduled,
        "draining worker must not claim run2"
    );

    let workers = srv
        .storage
        .workers()
        .list_workers_by_pool(pool.id)
        .await
        .unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].status, "offline");

    srv.stop().await;
}

#[tokio::test]
async fn m11_worker_drain_timeout_cancels_inflight_and_marks_crashed() {
    let srv = M11TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m11", "drain-timeout"))
        .await
        .expect("flow");
    let mut pool_cmd = UpsertWorkPool::new("m11-timeout-pool", "process");
    pool_cmd.base_job_template = json!({ "command": sleep_command(30_000) });
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(pool_cmd)
        .await
        .expect("pool");

    let run = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: None,
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "slow-run".to_string(),
            initial_state: RunState::scheduled(Some(now_utc())),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("run");
    let run_id: FlowRunId = run.id;

    let worker_shutdown = CancellationToken::new();
    let worker = RustflowWorker::new(
        WorkerConfig::new(srv.api_url(), "m11-timeout-pool", "w-timeout")
            .with_drain_timeout(Duration::from_millis(150)),
        Arc::new(ProcessDriver),
    );
    let worker_task = tokio::spawn(worker.run(worker_shutdown.clone()));

    let start_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let events = srv
            .storage
            .events()
            .list_events(
                &EventFilter {
                    name_prefix: Some("rustflow.worker.process_started".to_string()),
                    resource_id: Some(run_id.to_string()),
                    ..Default::default()
                },
                Pagination::new(5, 0),
            )
            .await
            .expect("list started");
        if !events.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < start_deadline,
            "slow run did not start in time"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    worker_shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(4), worker_task)
        .await
        .expect("worker must exit promptly after drain timeout")
        .expect("worker join ok")
        .expect("worker ok");

    let after = srv.storage.flow_runs().get_flow_run(run_id).await.unwrap();
    assert_eq!(after.state_type, StateType::Crashed);

    let workers = srv
        .storage
        .workers()
        .list_workers_by_pool(pool.id)
        .await
        .unwrap();
    assert_eq!(workers[0].status, "offline");

    srv.stop().await;
}

#[tokio::test]
async fn m11_rejects_overflowing_windows_and_cancels_scheduled_directly() {
    let srv = M11TestServer::start().await;

    let (st, flow) = srv
        .http_json(
            Method::POST,
            "/api/v1/flows",
            Some(json!({ "namespace": "m11", "name": "bounds-flow" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let flow_id_str = flow["flow"]["id"].as_str().expect("flow id");
    let flow_id = flow_id_str
        .parse::<rustflow_core::FlowId>()
        .expect("parse flow id");

    let (st, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow_id_str,
                "name": "overflow-catchup",
                "misfire_policy": "catch_up_latest",
                "catchup_window_secs": i64::MAX
            })),
        )
        .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow_id_str,
                "name": "overflow-exp",
                "late_run_expiration_secs": 10_000_000_000_000_i64
            })),
        )
        .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let run = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id,
            deployment_id: None,
            work_pool_id: None,
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "scheduled-cancel-target".to_string(),
            initial_state: RunState::scheduled(Some(now_utc() + ChronoDuration::hours(1))),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("create scheduled run");
    let run_id = run.id.to_string();

    let (st, cancel_resp) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/flow-runs/{run_id}/cancel"),
            Some(json!({ "message": "cancel before start" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK, "cancel response: {cancel_resp}");

    let (st, fetched) = srv
        .http_json(Method::GET, &format!("/api/v1/flow-runs/{run_id}"), None)
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(fetched["flow_run"]["state_type"], "cancelled");

    srv.stop().await;
}

#[tokio::test]
async fn m11_workspace_admin_cannot_escalate_or_access_other_workspace_governance() {
    use rustflow_core::{CreateApiKeyRecord, Role};
    use rustflow_server::auth::hash_api_key;

    let srv = M11TestServer::start().await;

    let staging_admin_raw = "rf_m11_staging_admin";
    let prod_op_raw = "rf_m11_prod_op";

    srv.storage
        .governance()
        .create_api_key(CreateApiKeyRecord {
            name: "staging-admin".to_string(),
            key_prefix: "rf_m11_s".to_string(),
            key_hash: hash_api_key(staging_admin_raw),
            role: Role::Admin,
            workspace: "staging".to_string(),
            expires_at: None,
        })
        .await
        .expect("staging admin key");
    let prod_key = srv
        .storage
        .governance()
        .create_api_key(CreateApiKeyRecord {
            name: "prod-op".to_string(),
            key_prefix: "rf_m11_p".to_string(),
            key_hash: hash_api_key(prod_op_raw),
            role: Role::Operator,
            workspace: "prod".to_string(),
            expires_at: None,
        })
        .await
        .expect("prod op key");

    async fn send_auth(
        addr: SocketAddr,
        method: Method,
        path: &str,
        token: &str,
        ws: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let stream = TcpStream::connect(addr).await.expect("tcp connect");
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
            .header("host", addr.to_string())
            .header("authorization", format!("Bearer {token}"))
            .header("x-rustflow-workspace", ws);
        if !payload.is_empty() {
            builder = builder.header("content-type", "application/json");
        }
        let req = builder.body(Full::new(payload)).expect("build request");
        let resp = sender.send_request(req).await.expect("send");
        let status = resp.status();
        let raw = resp.into_body().collect().await.expect("body").to_bytes();
        let json: Value = serde_json::from_slice(&raw)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&raw) }));
        (status, json)
    }

    // Attempt to escalate to wildcard workspace "*"
    let (st, _) = send_auth(
        srv.addr,
        Method::POST,
        "/api/v1/auth/keys",
        staging_admin_raw,
        "staging",
        Some(json!({ "name": "evil-wildcard", "role": "admin", "workspace": "*" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Listing keys must omit prod key
    let (st, keys_body) = send_auth(
        srv.addr,
        Method::GET,
        "/api/v1/auth/keys",
        staging_admin_raw,
        "staging",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let keys = keys_body["api_keys"].as_array().expect("api_keys array");
    assert!(keys.iter().any(|k| k["workspace"] == "staging"));
    assert!(keys.iter().all(|k| k["workspace"] == "staging"));

    // Deleting prod key must be forbidden
    let (st, _) = send_auth(
        srv.addr,
        Method::DELETE,
        &format!("/api/v1/auth/keys/{}", prod_key.id),
        staging_admin_raw,
        "staging",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Generate an audit entry in prod and staging
    let (st, _) = send_auth(
        srv.addr,
        Method::GET,
        "/api/v1/auth/whoami",
        prod_op_raw,
        "prod",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Staging admin querying audit-logs?workspace=prod must only receive staging entries
    let (st, audit_body) = send_auth(
        srv.addr,
        Method::GET,
        "/api/v1/audit-logs?workspace=prod&limit=50",
        staging_admin_raw,
        "staging",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let entries = audit_body["audit_logs"]
        .as_array()
        .expect("audit_logs array");
    assert!(
        entries.iter().all(|e| e["workspace"] == "staging"),
        "expected only staging audit entries, got: {entries:?}"
    );

    srv.stop().await;
}

#[tokio::test]
async fn m11_worker_session_fencing_and_stream_backpressure() {
    use rustflow_proto::v1;
    use rustflow_proto::v1::worker_service_client::WorkerServiceClient;
    use tonic::Code;
    use tonic::transport::Endpoint;

    let srv = M11TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m11", "session-fence"))
        .await
        .expect("flow");
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("m11-fence-pool", "process"))
        .await
        .expect("pool");

    let ch = Endpoint::from_shared(srv.api_url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut wc = WorkerServiceClient::new(ch);

    // 1. Malformed non-empty worker_id / session_id rejected with INVALID_ARGUMENT.
    let err = wc
        .poll_work(v1::PollWorkRequest {
            worker_id: "not-a-uuid".to_string(),
            work_pool_id: pool.id.to_string(),
            limit: 1,
            session_id: String::new(),
        })
        .await
        .expect_err("malformed worker_id");
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = wc
        .poll_work(v1::PollWorkRequest {
            worker_id: String::new(),
            work_pool_id: pool.id.to_string(),
            limit: 1,
            session_id: "bad-session".to_string(),
        })
        .await
        .expect_err("malformed session_id");
    assert_eq!(err.code(), Code::InvalidArgument);

    // 2. Register session A, then supersede with same-name session B.
    let reg_a = wc
        .register_worker(v1::RegisterWorkerRequest {
            work_pool_name: "m11-fence-pool".to_string(),
            worker_name: "same-name".to_string(),
            metadata_json: "{}".to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!reg_a.session_id.is_empty());

    let reg_b = wc
        .register_worker(v1::RegisterWorkerRequest {
            work_pool_name: "m11-fence-pool".to_string(),
            worker_name: "same-name".to_string(),
            metadata_json: "{}".to_string(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_ne!(reg_a.session_id, reg_b.session_id);

    // Stale session A heartbeat and claim must be rejected (Aborted / Conflict).
    let hb_err = wc
        .heartbeat(v1::HeartbeatRequest {
            gpu_inventory_json: None,
            worker_id: reg_a.worker_id.clone(),
            status: "online".to_string(),
            active_runs: 0,
            session_id: reg_a.session_id.clone(),
        })
        .await
        .expect_err("stale heartbeat");
    assert_eq!(hb_err.code(), Code::Aborted);

    let claim_err = wc
        .poll_work(v1::PollWorkRequest {
            worker_id: reg_a.worker_id.clone(),
            work_pool_id: pool.id.to_string(),
            limit: 1,
            session_id: reg_a.session_id.clone(),
        })
        .await
        .expect_err("stale poll");
    assert_eq!(claim_err.code(), Code::Aborted);

    // 3. Session B claims run 1; stale session A report_infra_event must fail precondition.
    let run1 = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: None,
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "fence-run-1".to_string(),
            initial_state: RunState::scheduled(Some(now_utc())),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("run1");
    let run2 = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: None,
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "fence-run-2".to_string(),
            initial_state: RunState::scheduled(Some(now_utc())),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("run2");

    // StreamWork with max_concurrent = 1 must deliver run1 and NOT claim run2 while run1 is active.
    let mut stream = wc
        .stream_work(v1::StreamWorkRequest {
            native_gpu_driver: String::new(),
            worker_id: reg_b.worker_id.clone(),
            work_pool_id: pool.id.to_string(),
            max_concurrent: 1,
            session_id: reg_b.session_id.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    let first = tokio::time::timeout(Duration::from_secs(2), stream.message())
        .await
        .expect("first assignment timeout")
        .expect("stream ok")
        .expect("first assignment");
    assert_eq!(first.flow_run.unwrap().id, run1.id.to_string());

    let second = tokio::time::timeout(Duration::from_millis(450), stream.message()).await;
    assert!(second.is_err(), "stream_work must respect max_concurrent=1");

    let ev_err = wc
        .report_infra_event(v1::ReportInfraEventRequest {
            worker_id: reg_a.worker_id,
            flow_run_id: run1.id.to_string(),
            event_kind: "process_failed".to_string(),
            message: "stale crash".to_string(),
            occurred_at: None,
            session_id: reg_a.session_id.clone(),
            expected_version: None,
        })
        .await
        .expect_err("stale infra event must be rejected");
    assert_eq!(ev_err.code(), Code::FailedPrecondition);

    let report = |worker_id: &str, session_id: &str, run: &rustflow_core::FlowRun, kind: &str| {
        v1::ReportInfraEventRequest {
            worker_id: worker_id.to_string(),
            session_id: session_id.to_string(),
            flow_run_id: run.id.to_string(),
            event_kind: kind.to_string(),
            message: "worker report".to_string(),
            occurred_at: None,
            expected_version: None,
        }
    };
    for kind in [
        "process_started",
        "process_exited",
        "crashed",
        "process_cancelled",
    ] {
        for bad_report in [
            report("", "", &run1, kind),
            report("", "", &run2, kind),
            report(&reg_b.worker_id, &reg_a.session_id, &run1, kind),
        ] {
            let err = wc.report_infra_event(bad_report).await.unwrap_err();
            assert_eq!(err.code(), Code::FailedPrecondition, "{kind}");
        }
    }
    let err = wc
        .report_infra_event(report("", &reg_b.session_id, &run1, "crashed"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    // Pre-session clients still send the owning worker ID.
    wc.report_infra_event(report(&reg_b.worker_id, "", &run1, "process_started"))
        .await
        .expect("legacy owner");
    wc.report_infra_event(report(
        &reg_b.worker_id,
        &reg_b.session_id,
        &run1,
        "process_exited",
    ))
    .await
    .expect("current owner");
    for (run, expected) in [(run1, StateType::Pending), (run2, StateType::Scheduled)] {
        let current = srv.storage.flow_runs().get_flow_run(run.id).await.unwrap();
        assert_eq!(current.state_type, expected);
    }

    srv.stop().await;
}

#[tokio::test]
async fn m11_auth_fail_closed_first_last_admin_strict_workspace_and_signal_cleanup() {
    use rustflow_core::CreateApiKeyRecord;
    use rustflow_proto::v1;
    use rustflow_proto::v1::orchestration_service_client::OrchestrationServiceClient;
    use rustflow_server::auth::hash_api_key;
    use tonic::Code;

    async fn send_raw(
        addr: SocketAddr,
        method: Method,
        path: &str,
        extra_headers: &[(&str, &str)],
        body: Vec<u8>,
    ) -> (StatusCode, Value) {
        let stream = TcpStream::connect(addr).await.expect("tcp connect");
        let io = TokioIo::new(stream);
        let (mut sender, conn) = http1::handshake(io).await.expect("http1 handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header("host", addr.to_string());
        for (k, v) in extra_headers {
            builder = builder.header(*k, *v);
        }
        let req = builder
            .body(Full::new(Bytes::from(body)))
            .expect("build request");
        let resp = sender.send_request(req).await.expect("send");
        let status = resp.status();
        let raw = resp.into_body().collect().await.expect("body").to_bytes();
        let json: Value = serde_json::from_slice(&raw)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&raw) }));
        (status, json)
    }

    // 1. Open mode: first key cannot be non-admin; cannot revoke last active admin key without static admin.
    let srv_open = M11TestServer::start().await;
    let (bad_st, _) = srv_open
        .http_json(
            Method::POST,
            "/api/v1/auth/keys",
            Some(json!({ "name": "first-op", "role": "operator", "workspace": "default" })),
        )
        .await;
    assert_eq!(bad_st, StatusCode::BAD_REQUEST);

    let (ok_st, admin_json) = srv_open
        .http_json(
            Method::POST,
            "/api/v1/auth/keys",
            Some(json!({ "name": "first-admin", "role": "admin", "workspace": "*" })),
        )
        .await;
    assert_eq!(ok_st, StatusCode::CREATED);
    let admin_key = admin_json["api_key"].as_str().unwrap().to_string();
    let admin_id = admin_json["record"]["id"].as_str().unwrap().to_string();
    let auth_hdr = format!("Bearer {admin_key}");

    let (rev_st, _) = send_raw(
        srv_open.addr,
        Method::DELETE,
        &format!("/api/v1/auth/keys/{admin_id}"),
        &[("authorization", &auth_hdr)],
        Vec::new(),
    )
    .await;
    assert_eq!(rev_st, StatusCode::CONFLICT);
    srv_open.stop().await;

    // 2. Expired sole DB key MUST fail closed (401), never fall back to anonymous admin.
    let srv_expired = M11TestServer::start().await;
    srv_expired
        .storage
        .governance()
        .create_api_key(CreateApiKeyRecord {
            name: "expired-admin".to_string(),
            key_prefix: "rf_expired".to_string(),
            key_hash: hash_api_key("rf_expired_secret"),
            role: rustflow_core::Role::Admin,
            workspace: "*".to_string(),
            expires_at: Some(now_utc() - chrono::Duration::seconds(60)),
        })
        .await
        .unwrap();
    let (st, _) = srv_expired
        .http_json(Method::GET, "/api/v1/flows", None)
        .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    srv_expired.stop().await;

    // 3. subscribe_signals on nonexistent run cleans up SignalHub entry immediately.
    let srv_sig = M11TestServer::start().await;
    let mut oc = OrchestrationServiceClient::connect(srv_sig.api_url())
        .await
        .unwrap();
    let missing = FlowRunId::new();
    let err = oc
        .subscribe_signals(v1::SubscribeSignalsRequest {
            flow_run_id: missing.to_string(),
        })
        .await
        .expect_err("nonexistent flow run must return NotFound");
    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(
        srv_sig.signals.active_channel_count(),
        0,
        "SignalHub leaked channel after failed subscribe_signals"
    );
    srv_sig.stop().await;

    // 4. Webhook auth (HMAC + 401 + 413 body cap) and strict_workspace_isolation.
    let mut wh_secrets = std::collections::BTreeMap::new();
    wh_secrets.insert("deploy".to_string(), "top-hook-secret".to_string());
    let srv_sec = M11TestServer::start_with(move |s| {
        s.with_api_keys(vec!["root-key".to_string()])
            .with_scoped_keys(vec![rustflow_core::ScopedApiKeyConfig {
                name: "staging-admin".to_string(),
                key: "staging-key".to_string(),
                role: rustflow_core::Role::Admin,
                workspace: "staging".to_string(),
            }])
            .with_strict_workspace_isolation(true)
            .with_webhook_secrets(wh_secrets)
    })
    .await;

    let (ws_blocked_st, _) = send_raw(
        srv_sec.addr,
        Method::GET,
        "/api/v1/variables",
        &[
            ("authorization", "Bearer staging-key"),
            ("x-rustflow-workspace", "staging"),
        ],
        Vec::new(),
    )
    .await;
    assert_eq!(ws_blocked_st, StatusCode::FORBIDDEN);
    let (ws_gov_st, _) = send_raw(
        srv_sec.addr,
        Method::GET,
        "/api/v1/auth/whoami",
        &[
            ("authorization", "Bearer staging-key"),
            ("x-rustflow-workspace", "staging"),
        ],
        Vec::new(),
    )
    .await;
    assert_eq!(ws_gov_st, StatusCode::OK);

    // Webhook without configured secret rejects unauthenticated when server auth is enabled.
    let (wh_unauth_st, _) = send_raw(
        srv_sec.addr,
        Method::POST,
        "/webhooks/other-slug",
        &[("content-type", "application/json")],
        br#"{"ok":true}"#.to_vec(),
    )
    .await;
    assert_eq!(wh_unauth_st, StatusCode::UNAUTHORIZED);

    // Configured slug rejects invalid signature, accepts valid HMAC-SHA256, rejects >256 KiB.
    let (wh_bad_sig_st, _) = send_raw(
        srv_sec.addr,
        Method::POST,
        "/webhooks/deploy",
        &[
            ("x-rustflow-webhook-signature", "sha256=deadbeef"),
            ("content-type", "application/json"),
        ],
        br#"{"x":1}"#.to_vec(),
    )
    .await;
    assert_eq!(wh_bad_sig_st, StatusCode::UNAUTHORIZED);

    let payload = br#"{"env":"prod"}"#;
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, b"top-hook-secret");
    let tag = ring::hmac::sign(&key, payload);
    let hex_sig: String = tag.as_ref().iter().map(|b| format!("{b:02x}")).collect();
    let sig_hdr = format!("sha256={hex_sig}");
    let (wh_ok_st, _) = send_raw(
        srv_sec.addr,
        Method::POST,
        "/webhooks/deploy",
        &[
            ("x-rustflow-webhook-signature", &sig_hdr),
            ("content-type", "application/json"),
        ],
        payload.to_vec(),
    )
    .await;
    assert_eq!(wh_ok_st, StatusCode::ACCEPTED);

    // Alias header X-Rustflow-Signature-256 is also accepted.
    let (wh_alias_st, _) = send_raw(
        srv_sec.addr,
        Method::POST,
        "/webhooks/deploy",
        &[
            ("x-rustflow-signature-256", &sig_hdr),
            ("content-type", "application/json"),
        ],
        payload.to_vec(),
    )
    .await;
    assert_eq!(wh_alias_st, StatusCode::ACCEPTED);

    // Scoped key on webhook without per-slug secret must be rejected under strict_workspace_isolation.
    let (wh_scoped_st, _) = send_raw(
        srv_sec.addr,
        Method::POST,
        "/webhooks/other-slug",
        &[
            ("authorization", "Bearer staging-key"),
            ("x-rustflow-workspace", "staging"),
            ("content-type", "application/json"),
        ],
        payload.to_vec(),
    )
    .await;
    assert_eq!(wh_scoped_st, StatusCode::FORBIDDEN);

    let oversized = format!(r#"{{"pad":"{}"}}"#, "a".repeat(300 * 1024));
    let (wh_big_st, _) = send_raw(
        srv_sec.addr,
        Method::POST,
        "/webhooks/deploy",
        &[
            ("x-rustflow-webhook-token", "top-hook-secret"),
            ("content-type", "application/json"),
        ],
        oversized.into_bytes(),
    )
    .await;
    assert_eq!(wh_big_st, StatusCode::PAYLOAD_TOO_LARGE);

    srv_sec.stop().await;
}

#[tokio::test]
async fn batch_a_first_key_guards_masked_secrets_cancel_old_and_backfill_idempotency() {
    // 1. Open mode with strict_workspace_isolation rejects expired or non-wildcard first key.
    let srv_boot = M11TestServer::start_with(|s| s.with_strict_workspace_isolation(true)).await;
    let past = (now_utc() - chrono::Duration::minutes(5)).to_rfc3339();
    let (st_exp, _) = srv_boot
        .http_json(
            Method::POST,
            "/api/v1/auth/keys",
            Some(json!({ "name": "k1", "role": "admin", "workspace": "*", "expires_at": past })),
        )
        .await;
    assert_eq!(st_exp, StatusCode::BAD_REQUEST);
    let (st_non_wild, _) = srv_boot
        .http_json(
            Method::POST,
            "/api/v1/auth/keys",
            Some(json!({ "name": "k2", "role": "admin", "workspace": "default" })),
        )
        .await;
    assert_eq!(st_non_wild, StatusCode::BAD_REQUEST);
    srv_boot.stop().await;

    // 2. Masked "********" preserves secret Variable and Block secret_fields on metadata updates.
    let srv = M11TestServer::start().await;
    let (st, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/variables",
            Some(json!({ "key": "api_tok", "value": "real-secret-99", "is_secret": true, "description": "v1" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st_upd, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/variables",
            Some(json!({ "key": "api_tok", "value": "********", "is_secret": true, "description": "v2" })),
        )
        .await;
    assert_eq!(st_upd, StatusCode::OK);
    let (_, var_body) = srv
        .http_json(Method::GET, "/api/v1/variables/api_tok", None)
        .await;
    assert_eq!(var_body["variable"]["value"], json!("real-secret-99"));
    assert_eq!(var_body["variable"]["description"], json!("v2"));

    let (st_blk, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/blocks",
            Some(json!({
                "block_type_slug": "secret-credential",
                "name": "prod-cred",
                "data": { "value": "blk-secret-42" },
                "description": "d1"
            })),
        )
        .await;
    assert_eq!(st_blk, StatusCode::OK);
    let (st_blk_upd, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/blocks",
            Some(json!({
                "block_type_slug": "secret-credential",
                "name": "prod-cred",
                "data": { "value": "********" },
                "description": "d2"
            })),
        )
        .await;
    assert_eq!(st_blk_upd, StatusCode::OK);
    let (_, blk_body) = srv
        .http_json(
            Method::GET,
            "/api/v1/blocks/secret-credential/prod-cred",
            None,
        )
        .await;
    assert_eq!(blk_body["block"]["data"]["value"], json!("blk-secret-42"));
    assert_eq!(blk_body["block"]["description"], json!("d2"));

    // 3. trigger_deployment CancelOld transitions Pending -> Cancelling (not directly Cancelled).
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("ba", "cancel-old-flow"))
        .await
        .unwrap();
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("ba-pool", "process"))
        .await
        .unwrap();
    let dep = srv
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            work_pool_id: Some(pool.id),
            concurrency_limit: Some(1),
            collision_strategy: rustflow_core::CollisionStrategy::CancelOld,
            schedule: Some(Schedule::Interval {
                seconds: 60,
                anchor_time: Some(now_utc()),
            }),
            ..UpsertDeployment::new(flow.id, "ba-dep")
        })
        .await
        .unwrap();
    let pending_run = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: Some(dep.id),
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "already-pending".to_string(),
            initial_state: RunState::pending(),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .unwrap();
    let (st_run, _) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{}/run", dep.id),
            Some(json!({})),
        )
        .await;
    assert_eq!(st_run, StatusCode::CREATED);
    let after_pending = srv
        .storage
        .flow_runs()
        .get_flow_run(pending_run.id)
        .await
        .unwrap();
    assert_eq!(after_pending.state_type, StateType::Cancelling);

    // 4. Backfill idempotency hit does not duplicate flow_runs_created metric or events.
    let t_start = now_utc() + chrono::Duration::minutes(2);
    let t_end = t_start + chrono::Duration::minutes(2);
    let (bf1, _) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{}/backfill", dep.id),
            Some(json!({ "start_time": t_start.to_rfc3339(), "end_time": t_end.to_rfc3339() })),
        )
        .await;
    assert_eq!(bf1, StatusCode::CREATED);
    let (_, stats1) = srv.http_json(Method::GET, "/api/v1/stats", None).await;
    let count1 = stats1["metrics"]["flow_runs_created_total"]
        .as_u64()
        .unwrap_or(0);
    let (bf2, _) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{}/backfill", dep.id),
            Some(json!({ "start_time": t_start.to_rfc3339(), "end_time": t_end.to_rfc3339() })),
        )
        .await;
    assert_eq!(bf2, StatusCode::CREATED);
    let (_, stats2) = srv.http_json(Method::GET, "/api/v1/stats", None).await;
    let count2 = stats2["metrics"]["flow_runs_created_total"]
        .as_u64()
        .unwrap_or(0);
    assert_eq!(
        count1, count2,
        "idempotent backfill must not double-count created metric"
    );

    srv.stop().await;
}
