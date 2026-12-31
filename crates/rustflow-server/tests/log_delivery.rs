//! Real gRPC log delivery through the SDK and server using in-memory SQLite.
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

struct LogServer {
    storage: Arc<SqliteStorage>,
    url: String,
    calls: Arc<AtomicUsize>,
    live: broadcast::Receiver<LogEntry>,
    shutdown: CancellationToken,
    _task: AbortOnDropHandle<()>,
}

impl LogServer {
    async fn start(lose_first_response: bool) -> Self {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let state = ServerState::new(storage.clone());
        let live = state.log_hub.subscribe();
        let shutdown = CancellationToken::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let app = rustflow_server::build_router_with_shutdown(state, shutdown.clone()).layer(
            from_fn_with_state(
                calls.clone(),
                move |State(calls): State<Arc<AtomicUsize>>, req: Request, next: Next| async move {
                    let logs = req.uri().path().ends_with("/StreamLogs");
                    let response = next.run(req).await;
                    if logs && calls.fetch_add(1, Ordering::SeqCst) == 0 && lose_first_response {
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
    let mut server = LogServer::start(false).await;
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
    let mut server = LogServer::start(true).await;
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
    let mut server = LogServer::start(false).await;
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
