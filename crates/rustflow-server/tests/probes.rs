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
    let result = tokio::spawn(check(options)).await;
    admin
        .execute(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .await
        .unwrap();
    admin.close().await;
    result.unwrap();
}
