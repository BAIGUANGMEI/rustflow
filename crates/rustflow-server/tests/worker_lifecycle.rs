//! Exercise worker shutdown when a real HTTP/2 connection is open but gRPC
//! response headers are delayed.
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Request, State};
use axum::middleware::{Next, from_fn_with_state};
use rustflow_core::UpsertWorkPool;
use rustflow_server::ServerState;
use rustflow_storage::{SqliteStorage, StorageBackend};
use rustflow_worker::{ProcessDriver, RustflowWorker, WorkerConfig};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

async fn shutdown_during(method: &'static str) {
    let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
    let pool = storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("pool", "process"))
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let trigger = shutdown.clone();
    let app =
        rustflow_server::build_router(ServerState::new(storage.clone())).layer(from_fn_with_state(
            trigger,
            move |State(trigger): State<CancellationToken>, req: Request, next: Next| async move {
                if req.uri().path().ends_with(method) {
                    trigger.cancel();
                    std::future::pending::<()>().await;
                }
                next.run(req).await
            },
        ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    }));
    let config = WorkerConfig::new(url, "pool", "test-worker")
        .with_api_key(None)
        .with_workspace(None);
    let worker = RustflowWorker::new(config, Arc::new(ProcessDriver));
    timeout(Duration::from_secs(3), worker.run(shutdown.clone()))
        .await
        .unwrap_or_else(|_| panic!("{method} blocked shutdown"))
        .unwrap();
    assert!(shutdown.is_cancelled(), "never reached {method}");
    let workers = storage
        .workers()
        .list_workers_by_pool(pool.id)
        .await
        .unwrap();
    if method == "/RegisterWorker" {
        assert!(workers.is_empty());
    } else {
        assert_eq!(workers.len(), 1);
        assert_eq!(workers[0].status, "offline");
    }
}

#[tokio::test]
async fn shutdown_interrupts_pending_registration() {
    shutdown_during("/RegisterWorker").await;
}

#[tokio::test]
async fn shutdown_interrupts_pending_work_stream_and_reports_offline() {
    shutdown_during("/StreamWork").await;
}
