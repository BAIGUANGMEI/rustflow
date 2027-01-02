//! Exercise the Kubernetes driver through the real client and an in-memory API.
#![cfg(feature = "kubernetes")]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::extract::Query;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use rustflow_worker::{
    InfraDriver, KubernetesDriver, KubernetesDriverConfig, LogStream, RenderedJob,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

const JOBS: &str = "/apis/batch/v1/namespaces/test/jobs";
const STATUS: &str = "/apis/batch/v1/namespaces/test/jobs/{job}/status";
const DELETE: &str = "/apis/batch/v1/namespaces/test/jobs/{job}";
const PODS: &str = "/api/v1/namespaces/test/pods";
const LOGS: &str = "/api/v1/namespaces/test/pods/example/log";

fn api(deleted: Arc<AtomicBool>) -> Router {
    Router::new()
        .route(
            JOBS,
            post(|Json(job): Json<Value>| async move { Json(job) }),
        )
        .route(
            DELETE,
            delete(move || async move {
                deleted.store(true, Ordering::SeqCst);
                Json(json!({"kind":"Status","apiVersion":"v1","status":"Success"}))
            }),
        )
        .route(
            PODS,
            get(|Query(query): Query<HashMap<String, String>>| async move {
                assert!(query["labelSelector"].starts_with("job-name=rustflow-job-"));
                Json(json!({
                    "kind":"PodList","apiVersion":"v1","metadata":{},
                    "items":[{"kind":"Pod","apiVersion":"v1","metadata":{"name":"example"}}]
                }))
            }),
        )
}

fn driver(api: Router) -> KubernetesDriver {
    KubernetesDriver::new(
        kube::Client::new(api, "test"),
        KubernetesDriverConfig {
            poll_interval: Duration::from_millis(100),
            ..Default::default()
        },
    )
}

fn job() -> RenderedJob {
    RenderedJob {
        gpu: None,
        command: vec!["test".into()],
        working_dir: None,
        env: HashMap::new(),
        image: Some("example".into()),
        network_mode: None,
        namespace: Some("test".into()),
        service_account: None,
    }
}

#[tokio::test]
async fn forwards_the_log_window_but_bounds_the_report_tail() {
    for success in [true, false] {
        let deleted = Arc::new(AtomicBool::new(false));
        let api = api(deleted.clone())
            .route(
                STATUS,
                get(move || async move {
                    let status = if success {
                        json!({"succeeded":1})
                    } else {
                        json!({"failed":1})
                    };
                    Json(
                        json!({"kind":"Job","apiVersion":"batch/v1","metadata":{},"status":status}),
                    )
                }),
            )
            .route(
                LOGS,
                get(
                    move |Query(query): Query<HashMap<String, String>>| async move {
                        assert_eq!(query["container"], "flow-run");
                        assert_eq!(query["tailLines"], "200");
                        assert_eq!(query["limitBytes"], "65536");
                        let mut logs = b"early diagnostics\n".to_vec();
                        if !success {
                            logs.push(0xff);
                        }
                        logs.extend_from_slice("雪".repeat(3_000).as_bytes());
                        logs.extend_from_slice(b"\r\nfinal message");
                        logs
                    },
                ),
            );
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let report = driver(api)
            .execute_with_logs(job(), CancellationToken::new(), Some(tx))
            .await
            .unwrap();
        assert!(deleted.load(Ordering::SeqCst));
        assert_eq!(report.success, success);
        let (tail, stream) = if success {
            (report.stdout_tail, LogStream::Stdout)
        } else {
            (report.stderr_tail, LogStream::Stderr)
        };
        assert!(tail.len() <= 4096 && tail.ends_with("\r\nfinal message"));
        assert!(!tail.contains('�'));
        let mut lines = Vec::new();
        while let Some(entry) = rx.recv().await {
            assert_eq!(entry.stream, stream);
            lines.push(entry.line);
        }
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], "early diagnostics");
        assert!(lines[1] == format!("{}{}", if success { "" } else { "�" }, "雪".repeat(3_000)));
        assert_eq!(lines[2], "final message");
    }
}

async fn completed() -> Json<Value> {
    Json(json!({"kind":"Job","apiVersion":"batch/v1","metadata":{},"status":{"succeeded":1}}))
}

#[tokio::test(start_paused = true)]
async fn cancellation_interrupts_a_stalled_status_poll_and_deletes_the_job() {
    let deleted = Arc::new(AtomicBool::new(false));
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    let api = api(deleted.clone()).route(
        STATUS,
        get(move || async move {
            trigger.cancel();
            std::future::pending::<&'static str>().await
        }),
    );
    let report = tokio::time::timeout(Duration::from_secs(1), driver(api).execute(job(), cancel))
        .await
        .expect("a pending status request blocked cancellation")
        .unwrap();
    assert!(deleted.load(Ordering::SeqCst));
    assert_eq!(report.exit_code, None);
    assert!(report.stderr_tail.contains("cancelled"));
}

#[tokio::test(start_paused = true)]
async fn interrupted_final_logs_preserve_the_result_and_diagnostics_so_far() {
    for cancelled in [true, false] {
        let deleted = Arc::new(AtomicBool::new(false));
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        let api = api(deleted.clone()).route(STATUS, get(completed)).route(
            LOGS,
            get(move || async move {
                use futures_util::stream::{self, StreamExt};
                let prefix = stream::iter([Ok::<_, std::io::Error>("partial line")]);
                let stall = stream::once(async move {
                    if cancelled {
                        trigger.cancel();
                    }
                    std::future::pending::<Result<&'static str, std::io::Error>>().await
                });
                axum::body::Body::from_stream(prefix.chain(stall))
            }),
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let limit = Duration::from_secs(if cancelled { 1 } else { 6 });
        let report = tokio::time::timeout(
            limit,
            driver(api).execute_with_logs(job(), cancel, Some(tx)),
        )
        .await
        .expect("a pending log request blocked completion")
        .unwrap();
        assert!(deleted.load(Ordering::SeqCst));
        assert!(report.success);
        assert_eq!(report.exit_code, Some(0));
        assert_eq!(report.stdout_tail, "partial line");
        assert_eq!(rx.try_recv().unwrap().line, "partial line");
    }
}

#[tokio::test(start_paused = true)]
async fn status_timeouts_are_counted_as_transient_failures_before_cleanup() {
    use std::sync::atomic::AtomicUsize;
    let deleted = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(AtomicUsize::new(0));
    let count = attempts.clone();
    let api = api(deleted.clone()).route(
        STATUS,
        get(move || async move {
            count.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<&'static str>().await
        }),
    );
    let err = tokio::time::timeout(
        Duration::from_secs(100),
        driver(api).execute(job(), CancellationToken::new()),
    )
    .await
    .expect("a pending status request blocked cleanup")
    .unwrap_err();
    assert!(err.to_string().contains("3 attempts"));
    assert!(deleted.load(Ordering::SeqCst));
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn stalled_create_and_cleanup_are_bounded() {
    let deleted = Arc::new(AtomicBool::new(false));
    let called = deleted.clone();
    let api = Router::new()
        .route(JOBS, post(std::future::pending::<&'static str>))
        .route(
            DELETE,
            delete(move || async move {
                called.store(true, Ordering::SeqCst);
                std::future::pending::<&'static str>().await
            }),
        );
    let err = tokio::time::timeout(
        Duration::from_secs(41),
        driver(api).execute(job(), CancellationToken::new()),
    )
    .await
    .expect("stalled create or deletion was not bounded")
    .unwrap_err();
    assert!(err.to_string().contains("timed out creating"));
    assert!(deleted.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn successful_status_poll_resets_transient_error_budget() {
    use std::sync::atomic::AtomicUsize;
    let deleted = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicUsize::new(0));
    let api = api(deleted.clone()).route(STATUS, get(move || async move {
        match count.fetch_add(1, Ordering::SeqCst) {
            2 => Ok(Json(json!({"kind":"Job","apiVersion":"batch/v1","metadata":{},"status":{"active":1}}))),
            5 => Ok(completed().await),
            _ => Err(axum::http::StatusCode::SERVICE_UNAVAILABLE),
        }
    })).route(LOGS, get(|| async { "done" }));
    let report = driver(api)
        .execute(job(), CancellationToken::new())
        .await
        .unwrap();
    assert!(report.success);
    assert_eq!(report.stdout_tail, "done");
    assert!(deleted.load(Ordering::SeqCst));
}
