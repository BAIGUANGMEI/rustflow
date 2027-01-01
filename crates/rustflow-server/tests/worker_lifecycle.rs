//! Exercise worker shutdown and launch checks over real HTTP/2 connections.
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BeforeLaunch {
    Ready,
    LookupDenied,
    RetryLookup,
    LookupUnavailable,
    RetrySubscription,
    SubscriptionDenied,
    Completed,
    Running,
    Cancelling,
    Cancelled,
    Reassigned,
    NewClaimCancelling,
    StartRejected,
    StartUnavailable,
    RetryCancellation,
    RetryTemplateFailure,
    CompletedBeforeStart,
    ReassignedBeforeStart,
    CancelledBeforeStart,
    CancelledWhileAcknowledging,
    SessionReplaced,
}

async fn change_state(storage: &SqliteStorage, id: rustflow_core::FlowRunId, state: RunState) {
    let run = storage.flow_runs().get_flow_run(id).await.unwrap();
    storage
        .flow_runs()
        .apply_flow_run_state(rustflow_core::ApplyFlowRunState {
            flow_run_id: id,
            expected_version: run.version,
            state,
            reason: None,
        })
        .await
        .unwrap();
}

async fn check_launch(scenario: BeforeLaunch, expected_state: StateType) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
    let directory = tempfile::tempdir().unwrap();
    let command = if scenario == BeforeLaunch::RetryTemplateFailure {
        vec![""]
    } else if cfg!(windows) {
        vec!["cmd", "/D", "/C", "echo launched>>marker.txt"]
    } else {
        vec!["sh", "-c", "echo launched >> marker.txt"]
    };
    let mut spec = UpsertWorkPool::new("pool", "process");
    spec.base_job_template = serde_json::json!({
        "command": command,
        "working_dir": directory.path()
    });
    let pool = storage.work_pools().upsert_work_pool(spec).await.unwrap();
    let flow = storage
        .flows()
        .upsert_flow(UpsertFlow::new("lifecycle", "launch"))
        .await
        .unwrap();
    let mut run = CreateFlowRun::new(flow.id, "assigned", RunState::scheduled(None));
    run.work_pool_id = Some(pool.id);
    let id = storage.flow_runs().create_flow_run(run).await.unwrap().id;

    let shutdown = CancellationToken::new();
    let trigger = shutdown.clone();
    #[derive(Default)]
    struct Calls {
        subscribes: AtomicUsize,
        lookups: AtomicUsize,
        reports: AtomicUsize,
    }
    let observed = Arc::new(Calls::default());
    let calls = observed.clone();
    let control = storage.clone();
    let state = ServerState::new(storage.clone());
    let coordinator = state.coordinator();
    let app = rustflow_server::build_router(state).layer(axum::middleware::from_fn(
        move |req: Request, next: Next| {
            let coordinator = coordinator.clone();
            let storage = control.clone();
            let trigger = trigger.clone();
            let calls = calls.clone();
            async move {
                let path = req.uri().path();
                if path.ends_with("/SubscribeSignals") {
                    let index = calls.subscribes.fetch_add(1, Ordering::SeqCst);
                    if scenario == BeforeLaunch::SubscriptionDenied {
                        trigger.cancel();
                        return tonic::Status::permission_denied("signals unavailable").into_http();
                    }
                    if scenario == BeforeLaunch::RetrySubscription && index < 2 {
                        return tonic::Status::unavailable("signals temporarily unavailable")
                            .into_http();
                    }
                }
                if path.ends_with("/GetFlowRun") {
                    // Stop accepting more work, but let the current assignment drain.
                    trigger.cancel();
                    let index = calls.lookups.fetch_add(1, Ordering::SeqCst);
                    if (scenario == BeforeLaunch::RetryLookup && index < 2)
                        || scenario == BeforeLaunch::LookupUnavailable
                    {
                        return tonic::Status::deadline_exceeded("temporary timeout").into_http();
                    }
                    if scenario == BeforeLaunch::LookupDenied {
                        return tonic::Status::permission_denied("run unavailable").into_http();
                    }
                    let next_state = match scenario {
                        BeforeLaunch::Completed => Some(RunState::completed()),
                        BeforeLaunch::Running => Some(RunState::running()),
                        BeforeLaunch::Cancelling | BeforeLaunch::RetryCancellation => {
                            Some(RunState::cancelling())
                        }
                        BeforeLaunch::Cancelled => Some(RunState::cancelled()),
                        BeforeLaunch::Reassigned => Some(RunState::pending()),
                        BeforeLaunch::NewClaimCancelling => {
                            // The same worker/session may receive a later claim on this run.
                            change_state(&storage, id, RunState::pending()).await;
                            Some(RunState::cancelling())
                        }
                        _ => None,
                    };
                    if let Some(state) = next_state {
                        change_state(&storage, id, state).await;
                    }
                }
                if path.ends_with("/ReportInfraEvent") {
                    let first = calls.reports.fetch_add(1, Ordering::SeqCst) == 0;
                    if scenario == BeforeLaunch::StartUnavailable
                        || (first
                            && matches!(
                                scenario,
                                BeforeLaunch::RetryTemplateFailure
                                    | BeforeLaunch::RetryCancellation
                            ))
                    {
                        return tonic::Status::unavailable("report unavailable").into_http();
                    }
                    if scenario == BeforeLaunch::StartRejected {
                        return tonic::Status::failed_precondition("claim lost").into_http();
                    }
                    if first {
                        // Inject the race after the worker's read, before the server
                        // can acknowledge the launch.
                        let state = match scenario {
                            BeforeLaunch::CancelledWhileAcknowledging => {
                                // The server accepted the launch, but its response hasn't
                                // reached the worker. Cancellation must work independently.
                                let _accepted = next.run(req).await;
                                coordinator
                                    .cancel_flow_run(id, "stop".into())
                                    .await
                                    .unwrap();
                                return std::future::pending().await;
                            }
                            BeforeLaunch::CompletedBeforeStart => Some(RunState::completed()),
                            BeforeLaunch::ReassignedBeforeStart => Some(RunState::pending()),
                            BeforeLaunch::CancelledBeforeStart => Some(RunState::cancelling()),
                            BeforeLaunch::SessionReplaced => {
                                storage
                                    .workers()
                                    .register_worker(
                                        rustflow_core::RegisterWorker::new(pool.id, "test-worker"),
                                        rustflow_core::now_utc(),
                                    )
                                    .await
                                    .unwrap();
                                None
                            }
                            _ => None,
                        };
                        if let Some(state) = state {
                            change_state(&storage, id, state).await;
                        }
                    }
                }
                next.run(req).await
            }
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
    timeout(Duration::from_secs(5), worker.run(shutdown.clone()))
        .await
        .expect("worker did not finish the assignment")
        .unwrap();
    assert!(shutdown.is_cancelled(), "worker never checked the run");
    let marker = directory.path().join("marker.txt");
    let launched = matches!(
        scenario,
        BeforeLaunch::Ready | BeforeLaunch::RetryLookup | BeforeLaunch::RetrySubscription
    );
    assert_eq!(marker.exists(), launched, "{scenario:?}");
    if launched {
        assert_eq!(std::fs::read_to_string(marker).unwrap().lines().count(), 1);
    }
    match scenario {
        BeforeLaunch::LookupDenied => assert_eq!(observed.lookups.load(Ordering::SeqCst), 1),
        BeforeLaunch::RetryLookup | BeforeLaunch::LookupUnavailable => {
            assert_eq!(observed.lookups.load(Ordering::SeqCst), 3);
        }
        BeforeLaunch::SubscriptionDenied => {
            assert_eq!(observed.subscribes.load(Ordering::SeqCst), 1)
        }
        BeforeLaunch::RetrySubscription => {
            assert_eq!(observed.subscribes.load(Ordering::SeqCst), 3)
        }
        _ => {}
    }
    let expected_reports = match scenario {
        _ if launched => 2,
        BeforeLaunch::CancelledBeforeStart | BeforeLaunch::CancelledWhileAcknowledging => 2,
        BeforeLaunch::RetryCancellation | BeforeLaunch::RetryTemplateFailure => 2,
        BeforeLaunch::StartRejected
        | BeforeLaunch::StartUnavailable
        | BeforeLaunch::Cancelling
        | BeforeLaunch::CompletedBeforeStart
        | BeforeLaunch::ReassignedBeforeStart
        | BeforeLaunch::SessionReplaced => 1,
        _ => 0,
    };
    assert_eq!(
        observed.reports.load(Ordering::SeqCst),
        expected_reports,
        "{scenario:?}"
    );
    let current = storage.flow_runs().get_flow_run(id).await.unwrap();
    assert_eq!(current.state_type, expected_state);
}

#[tokio::test]
async fn launch_requires_a_current_pending_assignment() {
    check_launch(BeforeLaunch::Ready, StateType::Pending).await;
    check_launch(BeforeLaunch::Completed, StateType::Completed).await;
    check_launch(BeforeLaunch::Running, StateType::Running).await;
    check_launch(BeforeLaunch::Reassigned, StateType::Pending).await;
}

#[tokio::test]
async fn launch_finalizes_an_outstanding_cancellation_only_once() {
    check_launch(BeforeLaunch::Cancelling, StateType::Cancelled).await;
    check_launch(BeforeLaunch::Cancelled, StateType::Cancelled).await;
}

#[tokio::test]
async fn old_assignment_cannot_finalize_a_new_claims_cancellation() {
    check_launch(BeforeLaunch::NewClaimCancelling, StateType::Cancelling).await;
}

#[tokio::test]
async fn launch_requires_a_successful_run_lookup() {
    check_launch(BeforeLaunch::LookupDenied, StateType::Pending).await;
}

#[tokio::test]
async fn launch_requires_acknowledgement_from_the_server() {
    check_launch(BeforeLaunch::StartRejected, StateType::Pending).await;
}

#[tokio::test]
async fn start_checks_the_latest_registration_before_acknowledging() {
    check_launch(BeforeLaunch::SessionReplaced, StateType::Pending).await;
}

#[tokio::test]
async fn start_checks_the_latest_version_before_acknowledging() {
    check_launch(BeforeLaunch::ReassignedBeforeStart, StateType::Pending).await;
}

#[tokio::test]
async fn start_respects_a_completed_run_and_a_late_cancellation() {
    check_launch(BeforeLaunch::CompletedBeforeStart, StateType::Completed).await;
    check_launch(BeforeLaunch::CancelledBeforeStart, StateType::Cancelled).await;
}

#[tokio::test]
async fn launch_retries_only_temporary_read_failures_within_a_limit() {
    check_launch(BeforeLaunch::RetryLookup, StateType::Pending).await;
    check_launch(BeforeLaunch::LookupUnavailable, StateType::Pending).await;
}

#[tokio::test]
async fn launch_requires_a_signal_subscription_and_recovers_from_a_temporary_outage() {
    check_launch(BeforeLaunch::SubscriptionDenied, StateType::Pending).await;
    check_launch(BeforeLaunch::RetrySubscription, StateType::Pending).await;
}

#[tokio::test]
async fn launch_handles_a_cancel_signal_even_if_the_start_response_stalls() {
    check_launch(
        BeforeLaunch::CancelledWhileAcknowledging,
        StateType::Cancelled,
    )
    .await;
}

#[tokio::test]
async fn transient_report_errors_retry_only_guarded_state_changes() {
    check_launch(BeforeLaunch::StartUnavailable, StateType::Pending).await;
    check_launch(BeforeLaunch::RetryCancellation, StateType::Cancelled).await;
    check_launch(BeforeLaunch::RetryTemplateFailure, StateType::Crashed).await;
}
