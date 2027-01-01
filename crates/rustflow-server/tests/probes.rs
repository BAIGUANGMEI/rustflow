//! Bound the total time spent on a scrape even if multiple queries stall.
use std::{net::SocketAddr, sync::Arc, time::Duration};

use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use rustflow_server::ServerState;
use rustflow_storage::PostgresStorage;
use sqlx::{AssertSqlSafe, Executor, PgPool, postgres::PgConnectOptions};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

async fn get(addr: SocketAddr, path: &str) -> (u16, String) {
    let socket = TcpStream::connect(addr).await.unwrap();
    let (mut client, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    let _task = AbortOnDropHandle::new(tokio::spawn(connection));
    let request = http::Request::get(path)
        .header(http::header::HOST, addr.to_string())
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = client.send_request(request).await.unwrap();
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn check(options: PgConnectOptions) {
    let lock_pool = PgPool::connect_with(options.clone()).await.unwrap();
    let db = PostgresStorage::connect_with_options(options, 8, 1, 10, true)
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();
    let app = rustflow_server::build_router_with_shutdown(
        ServerState::new(Arc::new(db)),
        shutdown.clone(),
    );
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap()
    }));
    assert_eq!(get(addr, "/readyz").await.0, 200);
    let mut tx = lock_pool.begin().await.unwrap();
    tx.execute("LOCK TABLE delivery_jobs, execution_waits IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let (live, ready, health, metrics, summary) =
        tokio::time::timeout(Duration::from_millis(3500), async {
            tokio::join!(
                get(addr, "/livez"),
                get(addr, "/readyz"),
                get(addr, "/healthz"),
                get(addr, "/metrics"),
                get(addr, "/api/v1/waits/summary")
            )
        })
        .await
        .expect("probes must not wait for database statement or pool timeouts");
    tx.rollback().await.unwrap();
    assert_eq!(live.0, 200);
    for (code, body) in [ready, health, summary] {
        assert_eq!(code, 503);
        assert!(body.contains("unavailable"));
        assert!(!body.contains("delivery_jobs"));
    }
    assert_eq!(metrics.0, 200);
    assert!(metrics.1.contains("rustflow_wait_wake_failures_total"));
    assert!(!metrics.1.contains("rustflow_wait_pending{"));
    let recovered = get(addr, "/metrics").await.1;
    for name in ["delivery", "waits"] {
        let sample = format!("rustflow_collector_up{{collector=\"{name}\"}}");
        assert!(metrics.1.contains(&format!("{sample} 0")));
        assert!(recovered.contains(&format!("{sample} 1")));
    }
    for path in ["/readyz", "/healthz", "/api/v1/waits/summary"] {
        assert_eq!(get(addr, path).await.0, 200);
    }
    shutdown.cancel();
    lock_pool.close().await;
}

#[tokio::test]
#[ignore = "Requires RUSTFLOW_TEST_POSTGRES_URL"]
async fn postgres_probes_recover_after_blocked_queries() {
    isolated_schema(check).await;
}

async fn isolated_schema<F: std::future::Future<Output = ()> + Send + 'static>(
    exercise: impl FnOnce(PgConnectOptions) -> F,
) {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_URL").unwrap();
    let admin = PgPool::connect(&url).await.unwrap();
    let schema = format!("rustflow_probes_{}", uuid::Uuid::now_v7().simple());
    let options = url
        .parse::<PgConnectOptions>()
        .unwrap()
        .options([("search_path", schema.as_str())]);
    admin
        .execute(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .await
        .unwrap();
    let result = tokio::spawn(exercise(options)).await;
    admin
        .execute(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .await
        .unwrap();
    admin.close().await;
    result.unwrap();
}

// A full page of failing writes used to keep later runs invisible forever.
async fn recover_backlog(options: PgConnectOptions) {
    use rustflow_core::{
        CreateFlowRun, RunState, StateType, UpsertDeployment, UpsertFlow, UpsertWorkPool,
    };
    use rustflow_storage::{StorageBackend, WaitKind, WaitSpec};
    use serde_json::json;

    let control = PgPool::connect_with(options.clone()).await.unwrap();
    let first = Arc::new(
        PostgresStorage::connect_with_options(options.clone(), 8, 1, 10, true)
            .await
            .unwrap(),
    );
    let second = Arc::new(
        PostgresStorage::connect_with_options(options, 8, 1, 10, true)
            .await
            .unwrap(),
    );
    let flow = first
        .flows()
        .upsert_flow(UpsertFlow::new("wake", "recovery"))
        .await
        .unwrap();
    let pool = first
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("recovery", "process"))
        .await
        .unwrap();
    let dep = first
        .deployments()
        .upsert_deployment(UpsertDeployment {
            work_pool_id: Some(pool.id),
            ..UpsertDeployment::new(flow.id, "wake")
        })
        .await
        .unwrap();
    let spec = WaitSpec {
        version: "1".into(),
        kind: WaitKind::Timer,
        timeout_ms: Some(0),
        prompt: None,
    };
    let mut runs = Vec::new();
    for i in 0..130 {
        let execution = format!("resume-{i}");
        first
            .waits()
            .register_wait(&execution, "gate", &spec)
            .await
            .unwrap();
        let mut state = RunState::new(StateType::Paused);
        state.details = json!({"rustflow_wait":"gate"});
        let mut cmd = CreateFlowRun::new(flow.id, execution.clone(), state);
        cmd.parameters = json!({"execution_id":execution});
        cmd.deployment_id = Some(dep.id);
        cmd.work_pool_id = Some(pool.id);
        let run = first.flow_runs().create_flow_run(cmd).await.unwrap();
        runs.push((run.id, run.version));
    }
    runs.sort_unstable();
    // Reject exactly the first 128 run IDs without blocking page two.
    control
        .execute(AssertSqlSafe(format!(
            "ALTER TABLE flow_runs ADD CONSTRAINT test_reject_first_page
         CHECK (state_type <> 'scheduled' OR id > '{}'::uuid)",
            runs[127].0
        )))
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let mut replicas = Vec::new();
    for storage in [first.clone(), second] {
        let server = ServerState::new(storage);
        let metrics = server.metrics.clone();
        let job = tokio::spawn(rustflow_server::run_background_only(
            server,
            shutdown.clone(),
        ));
        replicas.push((metrics, AbortOnDropHandle::new(job)));
    }
    for expected in [128, 0] {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if first.waits().wait_summary().await.unwrap().ready_runs == expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("wake scanner must recover later runs, then return to failed runs");
        if expected == 128 {
            assert_eq!(
                first
                    .flow_runs()
                    .get_flow_run(runs[129].0)
                    .await
                    .unwrap()
                    .state_type,
                StateType::Scheduled
            );
            control
                .execute("ALTER TABLE flow_runs DROP CONSTRAINT test_reject_first_page")
                .await
                .unwrap();
        }
    }
    shutdown.cancel();
    let mut scheduled = 0;
    let mut failures = 0;
    for (metrics, job) in replicas {
        job.await.unwrap().unwrap();
        let stats = metrics.snapshot();
        assert!(
            stats["wait_wake_last_scan_timestamp_seconds"]
                .as_u64()
                .unwrap()
                > 0
        );
        scheduled += stats["wait_wake_scheduled"].as_u64().unwrap();
        failures += stats["wait_wake_failures"].as_u64().unwrap();
    }
    assert_eq!(scheduled, 130);
    assert!(failures >= 128);
    for (id, version) in runs {
        let run = first.flow_runs().get_flow_run(id).await.unwrap();
        assert_eq!(run.state_type, StateType::Scheduled);
        assert_eq!(run.version, version + 1);
    }
    control.close().await;
}

#[tokio::test]
#[ignore = "Requires RUSTFLOW_TEST_POSTGRES_URL"]
async fn postgres_wake_retries_do_not_starve_later_runs() {
    isolated_schema(recover_backlog).await;
}
