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
