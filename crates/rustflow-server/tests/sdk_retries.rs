//! Simulate transport failure after a real gRPC write has committed.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::extract::Request;
use axum::middleware::{Next, from_fn};
use rustflow_core::{FlowRunFilter, Pagination, UpsertConcurrencyLimit};
use rustflow_proto::v1;
use rustflow_sdk_core::{ClientConfig, RustflowClient};
use rustflow_server::{ServerState, build_router};
use rustflow_storage::{SqliteStorage, StorageBackend};
use tokio::net::TcpListener;
use tonic::{Code, Status};

async fn check_lost_responses(code: Code) {
    let db = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = ClientConfig::new(format!("http://{}", listener.local_addr().unwrap()));
    cfg.max_retries = 1;
    cfg.initial_backoff = Duration::from_millis(1);
    let lose_next = Arc::new(AtomicBool::new(false));
    let lost = lose_next.clone();
    let app = build_router(ServerState::new(db.clone())).layer(from_fn(
        move |req: Request, next: Next| {
            let lost = lost.clone();
            async move {
                let response = next.run(req).await;
                if lost.swap(false, Ordering::SeqCst) {
                    return Status::new(code, "lost response after commit").into_http();
                }
                response
            }
        },
    ));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = RustflowClient::connect(cfg).await.unwrap();
    let flow = client.get_or_create_flow("tests", "retry").await.unwrap();
    let create = v1::CreateFlowRunRequest {
        flow_id: flow.id,
        name: "run".into(),
        ..Default::default()
    };

    // The keyed retry recovers the committed run without a second insert.
    lose_next.store(true, Ordering::SeqCst);
    let keyed = client
        .create_flow_run(v1::CreateFlowRunRequest {
            idempotency_key: Some("once".into()),
            ..create.clone()
        })
        .await
        .unwrap();

    // With no key, a retry would silently create a second record.
    lose_next.store(true, Ordering::SeqCst);
    let plain = client.create_flow_run(create).await;
    lose_next.store(true, Ordering::SeqCst);
    let task = client
        .create_task_run(v1::CreateTaskRunRequest {
            flow_run_id: keyed.id.clone(),
            name: "upload".into(),
            task_key: "upload".into(),
            ..Default::default()
        })
        .await;
    db.leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit::new("gpu", 5))
        .await
        .unwrap();
    lose_next.store(true, Ordering::SeqCst);
    let lease = client
        .acquire_lease("gpu", "worker", 1, Duration::from_secs(60))
        .await;

    let runs = db
        .flow_runs()
        .list_flow_runs(&FlowRunFilter::default(), Pagination::new(10, 0))
        .await
        .unwrap();
    let tasks = db
        .task_runs()
        .list_task_runs_by_flow_run(keyed.id.parse().unwrap())
        .await
        .unwrap();
    let limit = db
        .leases()
        .get_concurrency_limit_by_tag("gpu")
        .await
        .unwrap()
        .unwrap();
    assert_eq!((runs.len(), tasks.len(), limit.active_slots), (2, 1, 1));
    assert!(plain.is_err() && task.is_err() && lease.is_err());
    server.abort();
}

#[tokio::test]
async fn unavailable_after_commit_retries_only_idempotent_creates() {
    check_lost_responses(Code::Unavailable).await;
}

#[tokio::test]
async fn deadline_after_commit_retries_only_idempotent_creates() {
    check_lost_responses(Code::DeadlineExceeded).await;
}
