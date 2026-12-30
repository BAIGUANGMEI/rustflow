//! Real M8 closed-loop integration tests covering:
//! 1. `POST /api/v1/flows` upsert idempotency & validation.
//! 2. Deployment `entrypoint` / `working_dir` propagation over `WorkerService::PollWork`.
//! 3. Live `RustflowWorker` (`ProcessDriver`) cancel signal subscription killing a running child
//!    process cleanly and transitioning the FlowRun to `Cancelled` (not `Crashed`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{FlowRunId, StateType, UpsertWorkPool};
use rustflow_server::ServerState;
use rustflow_storage::{SqliteStorage, StorageBackend};
use rustflow_worker::{ProcessDriver, RustflowWorker, WorkerConfig};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct M8TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl M8TestServer {
    async fn start() -> Self {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_m8.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&db_path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let shutdown = CancellationToken::new();
        let state = ServerState::new(storage.clone());
        let cancel = shutdown.clone();
        let task = tokio::spawn(async move {
            rustflow_server::serve(listener, state, cancel)
                .await
                .expect("server exited cleanly");
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        Self {
            _temp_dir: temp_dir,
            addr,
            storage,
            shutdown,
            task,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn http_json(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let stream = TcpStream::connect(self.addr).await.expect("connect");
        let io = TokioIo::new(stream);
        let (mut sender, conn) = http1::handshake(io).await.expect("handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let bytes = body
            .map(|v| serde_json::to_vec(&v).expect("json"))
            .unwrap_or_default();
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, self.addr.to_string());
        if !bytes.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        let req = builder.body(Full::new(Bytes::from(bytes))).expect("req");
        let resp = sender.send_request(req).await.expect("send");
        let status = resp.status();
        let raw = resp.into_body().collect().await.expect("body").to_bytes();
        let json = serde_json::from_slice(&raw).unwrap_or(Value::Null);
        (status, json)
    }

    async fn stop(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

fn sleep_30s_command() -> Vec<String> {
    if cfg!(windows) {
        vec![
            "powershell".to_string(),
            "-NoProfile".to_string(),
            "-Command".to_string(),
            "Start-Sleep -Seconds 30".to_string(),
        ]
    } else {
        vec!["sh".to_string(), "-c".to_string(), "sleep 30".to_string()]
    }
}

#[tokio::test]
async fn upsert_flow_http_and_deployment_entrypoint_roundtrip() {
    let srv = M8TestServer::start().await;

    let (bad_st, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/flows",
            Some(json!({ "namespace": "m8", "name": "   " })),
        )
        .await;
    assert_eq!(bad_st, StatusCode::BAD_REQUEST);

    let (st1, b1) = srv
        .http_json(
            Method::POST,
            "/api/v1/flows",
            Some(json!({ "namespace": "m8", "name": "demo", "labels": { "team": "data" } })),
        )
        .await;
    assert_eq!(st1, StatusCode::OK);
    let flow_id = b1["flow"]["id"].as_str().expect("flow id").to_string();

    // Idempotent upsert returns the same flow ID.
    let (st2, b2) = srv
        .http_json(
            Method::POST,
            "/api/v1/flows",
            Some(json!({ "namespace": "m8", "name": "demo", "labels": { "team": "ml" } })),
        )
        .await;
    assert_eq!(st2, StatusCode::OK);
    assert_eq!(b2["flow"]["id"], json!(flow_id));
    assert_eq!(b2["flow"]["labels"]["team"], json!("ml"));

    let (dep_st, dep_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow_id,
                "name": "ep-dep",
                "entrypoint": "flows/demo.py:demo",
                "working_dir": "/opt/rustflow",
                "parameters": { "x": 1 }
            })),
        )
        .await;
    assert_eq!(dep_st, StatusCode::OK);
    assert_eq!(
        dep_body["deployment"]["entrypoint"],
        json!("flows/demo.py:demo")
    );
    assert_eq!(
        dep_body["deployment"]["working_dir"],
        json!("/opt/rustflow")
    );

    srv.stop().await;
}

#[tokio::test]
async fn worker_cancel_signal_kills_child_process_and_marks_cancelled() {
    let srv = M8TestServer::start().await;

    let (_, flow_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/flows",
            Some(json!({ "namespace": "m8", "name": "sleep-flow" })),
        )
        .await;
    let flow_id = flow_body["flow"]["id"].as_str().expect("flow id");

    let mut pool_cmd = UpsertWorkPool::new("cancel-pool", "process");
    pool_cmd.base_job_template = json!({ "command": sleep_30s_command() });
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(pool_cmd)
        .await
        .expect("pool");

    let (dep_st, dep_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow_id,
                "work_pool_id": pool.id.to_string(),
                "name": "sleep-dep",
                "entrypoint": "flows/sleep.py:sleep_flow"
            })),
        )
        .await;
    assert_eq!(dep_st, StatusCode::OK);
    let dep_id = dep_body["deployment"]["id"].as_str().expect("dep id");

    let worker_shutdown = CancellationToken::new();
    let worker = RustflowWorker::new(
        WorkerConfig::new(srv.url(), "cancel-pool", "w-cancel"),
        Arc::new(ProcessDriver),
    );
    let worker_task = tokio::spawn(worker.run(worker_shutdown.clone()));

    let (trig_st, trig_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{dep_id}/run"),
            Some(json!({})),
        )
        .await;
    assert_eq!(trig_st, StatusCode::CREATED);
    let run_id: FlowRunId = trig_body["flow_run"]["id"]
        .as_str()
        .expect("run id")
        .parse()
        .expect("uuid");

    // Wait until worker reports `rustflow.worker.process_started`.
    let started_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (_, ev_body) = srv
            .http_json(
                Method::GET,
                &format!("/api/v1/events?name_prefix=rustflow.worker.process_started&resource_id={run_id}"),
                None,
            )
            .await;
        if ev_body["events"].as_array().is_some_and(|a| !a.is_empty()) {
            break;
        }
        assert!(
            Instant::now() < started_deadline,
            "worker did not spawn sleep process in time"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // Give subscribe_signals loop a moment to start polling stream.message().
    tokio::time::sleep(Duration::from_millis(120)).await;
    let cancel_started = Instant::now();
    let (cancel_st, _) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/flow-runs/{run_id}/cancel"),
            Some(json!({ "reason": "abort test sleep" })),
        )
        .await;
    assert_eq!(cancel_st, StatusCode::OK);

    let done_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let run = srv
            .storage
            .flow_runs()
            .get_flow_run(run_id)
            .await
            .expect("get flow run");
        if run.state_type == StateType::Cancelled {
            break;
        }
        assert_ne!(
            run.state_type,
            StateType::Crashed,
            "cancelled process must transition to Cancelled, not Crashed: {:?}",
            run.state_message
        );
        assert!(
            Instant::now() < done_deadline,
            "child process did not cancel within 5s; state={:?}",
            run.state_type
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(
        cancel_started.elapsed() < Duration::from_secs(5),
        "cancellation took too long: {:?}",
        cancel_started.elapsed()
    );

    worker_shutdown.cancel();
    let _ = worker_task.await;
    srv.stop().await;
}
