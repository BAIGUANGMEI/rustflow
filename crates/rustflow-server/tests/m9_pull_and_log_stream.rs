//! Real M9 integration tests covering live `ProcessDriver` stdout/stderr streaming
//! over gRPC `StreamLogs` -> `LogHub` SSE -> persisted `logs`, including failing stderr tails.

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
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct M9TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl M9TestServer {
    async fn start() -> Self {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_m9.db");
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

fn live_stream_command() -> Vec<String> {
    if cfg!(windows) {
        vec![
            "powershell".to_string(),
            "-NoProfile".to_string(),
            "-Command".to_string(),
            "Write-Output 'm9-live-first'; [Console]::Error.WriteLine('m9-live-err'); Start-Sleep -Milliseconds 1200; Write-Output 'm9-live-last'"
                .to_string(),
        ]
    } else {
        vec![
            "sh".to_string(),
            "-c".to_string(),
            "echo m9-live-first; echo m9-live-err >&2; sleep 1.2; echo m9-live-last".to_string(),
        ]
    }
}

fn crash_stderr_command() -> Vec<String> {
    if cfg!(windows) {
        vec![
            "powershell".to_string(),
            "-NoProfile".to_string(),
            "-Command".to_string(),
            "[Console]::Error.WriteLine('fatal-startup-traceback'); exit 9".to_string(),
        ]
    } else {
        vec![
            "sh".to_string(),
            "-c".to_string(),
            "echo fatal-startup-traceback >&2; exit 9".to_string(),
        ]
    }
}

#[tokio::test]
async fn worker_streams_stdout_live_over_sse_before_process_exit() {
    let srv = M9TestServer::start().await;

    let (_, flow_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/flows",
            Some(json!({ "namespace": "m9", "name": "live-stream-flow" })),
        )
        .await;
    let flow_id = flow_body["flow"]["id"].as_str().expect("flow id");

    let mut pool_cmd = UpsertWorkPool::new("m9-live-pool", "process");
    pool_cmd.base_job_template = json!({ "command": live_stream_command() });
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
                "name": "m9-live-dep"
            })),
        )
        .await;
    assert_eq!(dep_st, StatusCode::OK);
    let dep_id = dep_body["deployment"]["id"].as_str().expect("dep id");

    let worker_shutdown = CancellationToken::new();
    let worker = RustflowWorker::new(
        WorkerConfig::new(srv.url(), "m9-live-pool", "w-live"),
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

    // Open raw HTTP/1.1 SSE connection to `/api/v1/logs/stream?flow_run_id=...`.
    let mut sse = TcpStream::connect(srv.addr).await.expect("sse connect");
    let req = format!(
        "GET /api/v1/logs/stream?flow_run_id={run_id} HTTP/1.1\r\nHost: {}\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n",
        srv.addr
    );
    sse.write_all(req.as_bytes()).await.expect("sse req");
    let mut lines = BufReader::new(sse).lines();

    let mut saw_first_live = false;
    let mut saw_err_live = false;
    let mut saw_last_live = false;
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline && !(saw_first_live && saw_err_live && saw_last_live) {
        let next = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .expect("sse timeout")
            .expect("sse io");
        let Some(line) = next else {
            break;
        };
        if let Some(payload) = line.strip_prefix("data:") {
            let trimmed = payload.trim();
            if trimmed.contains("m9-live-first") {
                saw_first_live = true;
            }
            if trimmed.contains("m9-live-err") {
                saw_err_live = true;
            }
            if trimmed.contains("m9-live-last") {
                saw_last_live = true;
            }
        }
    }
    assert!(saw_first_live, "did not receive live stdout first line");
    assert!(saw_err_live, "did not receive live stderr line");
    assert!(saw_last_live, "did not receive live stdout last line");

    let (_, logs_body) = srv
        .http_json(
            Method::GET,
            &format!("/api/v1/flow-runs/{run_id}/logs"),
            None,
        )
        .await;
    let entries = logs_body["logs"].as_array().expect("logs array");
    assert!(entries.iter().any(|l| {
        l["logger_name"] == "worker.process"
            && l["level"] == "INFO"
            && l["message"]
                .as_str()
                .is_some_and(|m| m.contains("m9-live-first"))
    }));
    assert!(entries.iter().any(|l| {
        l["logger_name"] == "worker.process"
            && l["level"] == "ERROR"
            && l["message"]
                .as_str()
                .is_some_and(|m| m.contains("m9-live-err"))
    }));

    worker_shutdown.cancel();
    let _ = worker_task.await;
    srv.stop().await;
}

#[tokio::test]
async fn worker_persists_stderr_traceback_before_marking_crashed() {
    let srv = M9TestServer::start().await;

    let (_, flow_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/flows",
            Some(json!({ "namespace": "m9", "name": "crash-log-flow" })),
        )
        .await;
    let flow_id = flow_body["flow"]["id"].as_str().expect("flow id");

    let mut pool_cmd = UpsertWorkPool::new("m9-crash-pool", "process");
    pool_cmd.base_job_template = json!({ "command": crash_stderr_command() });
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(pool_cmd)
        .await
        .expect("pool");

    let (_, dep_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow_id,
                "work_pool_id": pool.id.to_string(),
                "name": "m9-crash-dep"
            })),
        )
        .await;
    let dep_id = dep_body["deployment"]["id"].as_str().expect("dep id");

    let worker_shutdown = CancellationToken::new();
    let worker = RustflowWorker::new(
        WorkerConfig::new(srv.url(), "m9-crash-pool", "w-crash"),
        Arc::new(ProcessDriver),
    );
    let worker_task = tokio::spawn(worker.run(worker_shutdown.clone()));

    let (_, trig_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{dep_id}/run"),
            Some(json!({})),
        )
        .await;
    let run_id: FlowRunId = trig_body["flow_run"]["id"]
        .as_str()
        .expect("run id")
        .parse()
        .expect("uuid");

    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let run = srv
            .storage
            .flow_runs()
            .get_flow_run(run_id)
            .await
            .expect("get flow run");
        if run.state_type == StateType::Crashed {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "did not crash in time: {:?}",
            run.state_type
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // Because worker awaits `log_forwarder` before reporting `process_failed`, the traceback
    // MUST already be persisted the instant the run reaches `Crashed`.
    let (_, logs_body) = srv
        .http_json(
            Method::GET,
            &format!("/api/v1/flow-runs/{run_id}/logs"),
            None,
        )
        .await;
    let entries = logs_body["logs"].as_array().expect("logs array");
    assert!(
        entries.iter().any(|l| {
            l["level"] == "ERROR"
                && l["logger_name"] == "worker.process"
                && l["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("fatal-startup-traceback"))
        }),
        "missing stderr traceback in logs: {entries:?}"
    );

    worker_shutdown.cancel();
    let _ = worker_task.await;
    srv.stop().await;
}
