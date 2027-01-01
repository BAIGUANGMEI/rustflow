//! Exercise gRPC and HTTP log delivery against SQLite and PostgreSQL.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::extract::{Request, State};
use axum::middleware::{Next, from_fn_with_state};
use rustflow_core::{LogEntry, LogFilter, Pagination};
use rustflow_sdk_core::{ClientConfig, LogBatcher, RustflowClient};
use rustflow_server::ServerState;
use rustflow_storage::{SqliteStorage, StorageBackend};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    LoseFirstReply,
    UnavailableOnce,
    InvalidArgument,
}

struct LogServer {
    storage: Arc<dyn StorageBackend>,
    url: String,
    calls: Arc<AtomicUsize>,
    live: broadcast::Receiver<LogEntry>,
    shutdown: CancellationToken,
    _task: AbortOnDropHandle<()>,
}

impl LogServer {
    async fn start(fault: Fault) -> Self {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        Self::with_storage(fault, storage).await
    }

    async fn with_storage(fault: Fault, storage: Arc<dyn StorageBackend>) -> Self {
        let state = ServerState::new(storage.clone());
        let live = state.log_hub.subscribe();
        let shutdown = CancellationToken::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let app = rustflow_server::build_router_with_shutdown(state, shutdown.clone()).layer(
            from_fn_with_state(
                calls.clone(),
                move |State(calls): State<Arc<AtomicUsize>>, req: Request, next: Next| async move {
                    if !req.uri().path().ends_with("/StreamLogs") {
                        return next.run(req).await;
                    }
                    let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                    if fault == Fault::InvalidArgument {
                        return tonic::Status::invalid_argument("bad record").into_http();
                    }
                    if first && fault == Fault::UnavailableOnce {
                        return tonic::Status::unavailable("temporary outage").into_http();
                    }
                    let response = next.run(req).await;
                    if first && fault == Fault::LoseFirstReply {
                        return tonic::Status::unavailable("reply lost after commit").into_http();
                    }
                    response
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = AbortOnDropHandle::new(tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        }));
        Self {
            storage,
            url,
            calls,
            live,
            shutdown,
            _task: task,
        }
    }

    async fn batcher(&self) -> LogBatcher {
        let mut config = ClientConfig::new(self.url.clone())
            .with_api_key(None)
            .with_workspace(None);
        config.log_batch_size = 16;
        config.log_flush_interval = Duration::from_secs(60);
        LogBatcher::spawn(RustflowClient::connect(config).await.unwrap())
    }
}

impl Drop for LogServer {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

#[tokio::test]
async fn closing_an_sdk_batcher_respects_the_batch_size_and_drains_the_last_batch() {
    let mut server = LogServer::start(Fault::None).await;
    let batcher = server.batcher().await;
    let sender = batcher.sender();
    for i in 0..40 {
        sender.emit(None, None, "INFO", "sdk", format!("line {i}"));
    }
    assert_eq!(batcher.flush_and_close().await.unwrap(), 40);
    assert_eq!(server.calls.load(Ordering::SeqCst), 3);
    for i in 0..40 {
        assert_eq!(server.live.try_recv().unwrap().message, format!("line {i}"));
    }
    assert!(server.live.try_recv().is_err());
    drop(sender);
}

#[tokio::test]
async fn lost_log_acknowledgement_does_not_duplicate_storage_or_notifications() {
    let mut server = LogServer::start(Fault::LoseFirstReply).await;
    let batcher = server.batcher().await;
    batcher
        .sender()
        .emit(None, None, "INFO", "sdk", "persist once");
    batcher.flush_and_close().await.unwrap();
    assert_eq!(server.calls.load(Ordering::SeqCst), 2);
    let logs = server
        .storage
        .logs()
        .query_logs(&LogFilter::default(), Pagination::new(10, 0))
        .await
        .unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(server.live.try_recv().unwrap().id, logs[0].id);
    assert!(server.live.try_recv().is_err());
}

#[tokio::test]
async fn a_dropped_session_drains_queued_logs_even_with_an_outstanding_sender() {
    let mut server = LogServer::start(Fault::None).await;
    let batcher = server.batcher().await;
    let sender = batcher.sender();
    sender.emit(None, None, "INFO", "sdk", "final line");
    drop(batcher);
    let last = tokio::time::timeout(Duration::from_secs(2), server.live.recv())
        .await
        .expect("dropped session failed to flush its last entry")
        .unwrap();
    assert_eq!(last.message, "final line");
    drop(sender);
}

#[tokio::test]
async fn shutdown_does_not_acknowledge_an_unfinished_log_stream_as_complete() {
    use rustflow_proto::v1::{
        LogEntryMessage, orchestration_service_client::OrchestrationServiceClient,
    };
    let mut server = LogServer::start(Fault::None).await;
    let mut client = OrchestrationServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let prefix = tokio_stream::iter((0..128).map(|n| LogEntryMessage {
        id: uuid::Uuid::now_v7().to_string(),
        message: format!("before shutdown {n}"),
        ..Default::default()
    }));
    // Keep the client stream open even after the first storage batch commits.
    let stream = futures_util::StreamExt::chain(prefix, futures_util::stream::pending());
    let rpc = client.stream_logs(stream);
    let interrupt = async {
        assert_eq!(
            server.live.recv().await.unwrap().message,
            "before shutdown 0"
        );
        server.shutdown.cancel();
    };
    let (response, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(rpc, interrupt)
    })
    .await
    .expect("log RPC did not terminate");
    assert_eq!(response.unwrap_err().code(), tonic::Code::Unavailable);
    let stored = server
        .storage
        .logs()
        .query_logs(&LogFilter::default(), Pagination::new(200, 0))
        .await
        .unwrap();
    assert_eq!(stored.len(), 128);
}

#[tokio::test]
async fn sdk_log_retries_only_transient_failures_within_the_configured_budget() {
    for (fault, retries, expected_calls, expected_rows) in [
        (Fault::InvalidArgument, 3, 1, 0),
        (Fault::UnavailableOnce, 0, 1, 0),
        (Fault::UnavailableOnce, 1, 2, 1),
    ] {
        let server = LogServer::start(fault).await;
        let mut config = ClientConfig::new(server.url.clone())
            .with_api_key(None)
            .with_workspace(None);
        config.max_retries = retries;
        let batcher = LogBatcher::spawn(RustflowClient::connect(config).await.unwrap());
        batcher.sender().emit(None, None, "WARN", "client", "entry");
        assert_eq!(batcher.flush_and_close().await.unwrap(), expected_rows);
        assert_eq!(server.calls.load(Ordering::SeqCst), expected_calls);
    }
}

#[tokio::test]
async fn worker_retries_transient_log_delivery_before_reporting_job_failure() {
    use rustflow_core::{CreateFlowRun, RunState, StateType, UpsertFlow, UpsertWorkPool};
    use rustflow_worker::{ProcessDriver, RustflowWorker, WorkerConfig};
    for (fault, requests, stored) in [
        (Fault::UnavailableOnce, 2, 1),
        (Fault::LoseFirstReply, 2, 1),
        (Fault::InvalidArgument, 1, 0),
    ] {
        let mut server = LogServer::start(fault).await;
        let mut spec = UpsertWorkPool::new("logs", "process");
        let command = if cfg!(windows) {
            vec!["cmd", "/D", "/C", "echo final-line & exit /b 7"]
        } else {
            vec!["sh", "-c", "echo final-line; exit 7"]
        };
        spec.base_job_template = serde_json::json!({ "command":command });
        let pool = server
            .storage
            .work_pools()
            .upsert_work_pool(spec)
            .await
            .unwrap();
        let flow = server
            .storage
            .flows()
            .upsert_flow(UpsertFlow::new("log-test", "output"))
            .await
            .unwrap();
        let mut run = CreateFlowRun::new(flow.id, "exit-seven", RunState::scheduled(None));
        run.work_pool_id = Some(pool.id);
        let run = server
            .storage
            .flow_runs()
            .create_flow_run(run)
            .await
            .unwrap();
        let shutdown = CancellationToken::new();
        let worker = RustflowWorker::new(
            WorkerConfig::new(&server.url, "logs", "worker")
                .with_api_key(None)
                .with_workspace(None),
            Arc::new(ProcessDriver),
        );
        let handle = AbortOnDropHandle::new(tokio::spawn(worker.run(shutdown.clone())));
        tokio::time::timeout(Duration::from_secs(5), async {
            while server
                .storage
                .flow_runs()
                .get_flow_run(run.id)
                .await
                .unwrap()
                .state_type
                != StateType::Crashed
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker did not report the process failure");
        let logs = server
            .storage
            .logs()
            .list_logs_by_flow_run(run.id, Pagination::new(8, 0))
            .await
            .unwrap();
        assert_eq!(server.calls.load(Ordering::SeqCst), requests);
        assert_eq!(logs.len(), stored);
        if let Some(entry) = logs.first() {
            assert_eq!(entry.message.trim(), "final-line");
            assert_eq!(entry.id, server.live.try_recv().unwrap().id);
        }
        assert!(server.live.try_recv().is_err());
        shutdown.cancel();
        handle.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn sparse_logs_become_visible_before_the_client_closes_the_stream() {
    use rustflow_proto::v1::{
        LogEntryMessage, orchestration_service_client::OrchestrationServiceClient,
    };
    use tokio_stream::wrappers::ReceiverStream;
    let mut server = LogServer::start(Fault::None).await;
    let mut client = OrchestrationServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::mpsc::channel(4);
    let send = async {
        for message in ["first", "second"] {
            tx.send(LogEntryMessage {
                message: message.to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
            let observed = tokio::time::timeout(Duration::from_secs(2), server.live.recv())
                .await
                .expect("entry is hidden until the RPC finishes")
                .unwrap();
            assert_eq!(observed.message, message);
        }
        drop(tx);
    };
    let (result, ()) = tokio::join!(client.stream_logs(ReceiverStream::new(rx)), send);
    assert_eq!(result.unwrap().into_inner().accepted, 2);
}

#[tokio::test]
async fn a_record_larger_than_the_buffer_target_stays_intact_and_in_order() {
    use rustflow_proto::v1::{
        LogEntryMessage, orchestration_service_client::OrchestrationServiceClient,
    };
    let mut server = LogServer::start(Fault::None).await;
    let mut client = OrchestrationServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let large = "雪".repeat(700_000);
    let entries = ["prefix".to_string(), large.clone(), "suffix".to_string()].map(|message| {
        LogEntryMessage {
            message,
            ..Default::default()
        }
    });
    let response = client
        .stream_logs(tokio_stream::iter(entries))
        .await
        .unwrap();
    assert_eq!(response.into_inner().accepted, 3);
    assert_eq!(server.live.try_recv().unwrap().message, "prefix");
    assert!(server.live.try_recv().unwrap().message == large);
    assert_eq!(server.live.try_recv().unwrap().message, "suffix");
    assert!(server.live.try_recv().is_err());
}

#[tokio::test]
async fn an_oversized_sdk_message_does_not_discard_neighbouring_logs() {
    let mut server = LogServer::start(Fault::LoseFirstReply).await;
    let batcher = server.batcher().await;
    let sender = batcher.sender();
    let message = "雪🚀".repeat(600_000);
    assert!(message.len() > 4 * 1024 * 1024);
    for item in ["before", &message, "after"] {
        sender.emit(None, None, "INFO", "test", item);
    }
    batcher.flush_and_close().await.unwrap();
    let mut records = Vec::new();
    while let Ok(record) = server.live.try_recv() {
        records.push(record);
    }
    assert!(records.len() >= 4, "received {} records", records.len());
    assert_eq!(records.first().unwrap().message, "before");
    assert_eq!(records.last().unwrap().message, "after");
    let body = &records[1..records.len() - 1];
    assert!(body.iter().all(|entry| entry.timestamp == body[0].timestamp
        && entry.level == "INFO"
        && entry.logger_name == "test"));
    let combined: String = body.iter().map(|entry| entry.message.as_str()).collect();
    assert_eq!(combined.len(), message.len());
    assert!(combined == message);
    assert_eq!(server.calls.load(Ordering::SeqCst), 2);
}

async fn check_diagnostics_with_nul(mut server: LogServer, displayed: &str) {
    use rustflow_core::{CreateFlowRun, RunState, StateType, UpsertFlow};
    use rustflow_proto::v1::{ReportInfraEventRequest, worker_service_client::WorkerServiceClient};

    let flow = server
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("diagnostic", "test"))
        .await
        .unwrap();
    let run = server
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(flow.id, "test", RunState::pending()))
        .await
        .unwrap();
    let mut client = WorkerServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let report = client
        .report_infra_event(ReportInfraEventRequest {
            flow_run_id: run.id.to_string(),
            event_kind: "process_failed".into(),
            message: "err\0tail".into(),
            ..Default::default()
        })
        .await;
    let batcher = server.batcher().await;
    let sender = batcher.sender();
    for text in ["before", "err\0tail", "after"] {
        sender.emit(Some(run.id), None, "ERR\0OR", "worker\0test", text);
    }
    let accepted = batcher.flush_and_close().await.unwrap();
    assert_eq!(
        accepted,
        3,
        "worker report status: {:?}",
        report.as_ref().err()
    );
    report.unwrap();
    let failed = server
        .storage
        .flow_runs()
        .get_flow_run(run.id)
        .await
        .unwrap();
    assert_eq!(failed.state_type, StateType::Crashed);
    assert_eq!(failed.state_message, Some(format!("err{displayed}tail")));
    let logs = server
        .storage
        .logs()
        .list_logs_by_flow_run(run.id, Pagination::new(4, 0))
        .await
        .unwrap();
    assert_eq!(logs.len(), 3);
    assert_eq!(logs[1].message, format!("err{displayed}tail"));
    assert_eq!(logs[1].level, format!("ERR{displayed}OR"));
    assert_eq!(logs[1].logger_name, format!("worker{displayed}test"));
    for log in logs {
        assert_eq!(server.live.try_recv().unwrap(), log);
    }
    check_http_diagnostics_with_nul(&mut server, displayed).await;
}

async fn check_http_diagnostics_with_nul(server: &mut LogServer, displayed: &str) {
    use http_body_util::{BodyExt, Full};
    use hyper::body::Bytes;
    use hyper_util::rt::TokioIo;
    use serde_json::json;

    let host = server.url.strip_prefix("http://").unwrap();
    let socket = tokio::net::TcpStream::connect(host).await.unwrap();
    let (mut client, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    let _connection = AbortOnDropHandle::new(tokio::spawn(connection));
    let body = json!({
        "logs": [
            { "level": "IN\0FO", "message": "http\0tail", "logger_name": "a\0b" },
            { "level": "INFO", "message": "next", "logger_name": "http" }
        ]
    });
    let request = http::Request::post("/api/v1/logs")
        .header(http::header::HOST, host)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let response = client.send_request(request).await.unwrap();
    assert_eq!(response.status(), http::StatusCode::CREATED);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
        json!({ "accepted": 2 })
    );
    let first = server.live.try_recv().unwrap();
    let second = server.live.try_recv().unwrap();
    assert_eq!(first.level, format!("IN{displayed}FO"));
    assert_eq!(first.message, format!("http{displayed}tail"));
    assert_eq!(first.logger_name, format!("a{displayed}b"));
    assert_eq!(second.message, "next");
    let stored = server
        .storage
        .logs()
        .query_logs(&LogFilter::default(), Pagination::new(8, 0))
        .await
        .unwrap();
    assert!(stored.contains(&first));
    assert!(stored.contains(&second));
    assert!(server.live.try_recv().is_err());
}

#[tokio::test]
async fn sqlite_diagnostics_preserve_nul() {
    check_diagnostics_with_nul(LogServer::start(Fault::None).await, "\0").await;
}

#[tokio::test]
#[ignore = "Requires RUSTFLOW_TEST_POSTGRES_URL pointing to a running PostgreSQL instance"]
async fn postgres_diagnostics_with_nul_preserve_batch_and_terminal_state() {
    use rustflow_storage::PostgresStorage;
    use sqlx::{AssertSqlSafe, Executor, PgPool, postgres::PgConnectOptions};
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_URL").unwrap();
    let admin = PgPool::connect(&url).await.unwrap();
    let schema = format!("rustflow_logs_{}", uuid::Uuid::now_v7().simple());
    let options = url
        .parse::<PgConnectOptions>()
        .unwrap()
        .options([("search_path", schema.as_str())]);
    admin
        .execute(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .await
        .unwrap();
    let result = tokio::spawn(async move {
        let storage = PostgresStorage::connect_with_options(options, 4, 1, 10, true)
            .await
            .unwrap();
        let server = LogServer::with_storage(Fault::None, Arc::new(storage)).await;
        check_diagnostics_with_nul(server, "␀").await;
    })
    .await;
    admin
        .execute(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .await
        .unwrap();
    admin.close().await;
    result.unwrap();
}
