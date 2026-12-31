//! Exercise worker shutdown when a real HTTP/2 connection is open but gRPC
//! response headers are delayed.
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Request, State};
use axum::middleware::{Next, from_fn_with_state};
use rustflow_core::{CreateFlowRun, RunState, StateType, UpsertFlow, UpsertWorkPool};
use rustflow_server::ServerState;
use rustflow_storage::{SqliteStorage, StorageBackend};
use rustflow_worker::{ProcessDriver, RustflowWorker, WorkerConfig};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

async fn shutdown_during(method: &'static str) {
    let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
    let mut spec = UpsertWorkPool::new("pool", "process");
    spec.base_job_template = serde_json::json!({ "command": ["must-not-be-spawned"] });
    let pool = storage.work_pools().upsert_work_pool(spec).await.unwrap();
    let run = if matches!(
        method,
        "/SubscribeSignals" | "/GetFlowRun" | "/ReportInfraEvent"
    ) {
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("lifecycle", "shutdown"))
            .await
            .unwrap();
        let mut run = CreateFlowRun::new(flow.id, "unstarted", RunState::scheduled(None));
        run.work_pool_id = Some(pool.id);
        Some(storage.flow_runs().create_flow_run(run).await.unwrap())
    } else {
        None
    };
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
        .with_drain_timeout(Duration::ZERO)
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
    if let Some(run) = run {
        // The reaper can return an unstarted pending claim to the queue.
        let unstarted = storage.flow_runs().get_flow_run(run.id).await.unwrap();
        assert_eq!(unstarted.state_type, StateType::Pending);
    }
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

#[tokio::test]
async fn immediate_shutdown_interrupts_a_stalled_signal_subscription() {
    shutdown_during("/SubscribeSignals").await;
}

#[tokio::test]
async fn immediate_shutdown_interrupts_a_stalled_pre_launch_state_check() {
    shutdown_during("/GetFlowRun").await;
}

#[tokio::test]
async fn immediate_shutdown_interrupts_a_stalled_start_event() {
    shutdown_during("/ReportInfraEvent").await;
}
