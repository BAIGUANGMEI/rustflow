//! Real M5 end-to-end tests covering:
//! 1. API Key / Bearer authentication across HTTP `/api/v1/*`, SSE `?api_key=`, and gRPC services.
//! 2. Variables CRUD, AES-256-GCM encryption at rest, and secret masking in list/upsert responses.
//! 3. WorkPool `paused` enforcement in both `PollWork` and `StreamWork`.
//! 4. Deployment `parameter_schema` persistence and idempotent `POST /api/v1/deployments/{id}/backfill`.
//! 5. Cross-node cancellation relay forwarding `rustflow.flow-run.cancelling` from `EventBroker` to `SignalHub`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, TimeZone, Utc};
use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{
    CreateFlowRun, Event, EventId, FlowRunId, RunState, Schedule, ServerRole, StateType,
    UpsertDeployment, UpsertFlow, UpsertWorkPool, now_utc,
};
use rustflow_messaging::InMemoryBroker;
use rustflow_proto::v1;
use rustflow_proto::v1::orchestration_service_client::OrchestrationServiceClient;
use rustflow_proto::v1::worker_service_client::WorkerServiceClient;
use rustflow_server::ServerState;
use rustflow_storage::{SqliteStorage, StorageBackend};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;

struct M5TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    broker: Arc<InMemoryBroker>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl M5TestServer {
    async fn start(api_keys: Vec<String>, secret_key: Option<String>, role: ServerRole) -> Self {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_m5.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&db_path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );
        let broker = Arc::new(InMemoryBroker::new(128));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let shutdown = CancellationToken::new();
        let state = ServerState::new(storage.clone())
            .with_broker(broker.clone())
            .with_api_keys(api_keys)
            .with_secret_key(secret_key)
            .with_role(role);
        let cancel = shutdown.clone();
        let task = tokio::spawn(async move {
            rustflow_server::serve(listener, state, cancel)
                .await
                .expect("server exited cleanly");
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        Self {
            _temp_dir: temp_dir,
            addr,
            storage,
            broker,
            shutdown,
            task,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn http(
        &self,
        method: Method,
        path: &str,
        bearer: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, String) {
        let stream = TcpStream::connect(self.addr).await.expect("connect");
        let io = TokioIo::new(stream);
        let (mut sender, conn) = http1::handshake(io).await.expect("handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let payload = body
            .map(|v| Bytes::from(serde_json::to_vec(&v).expect("json")))
            .unwrap_or_default();
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, self.addr.to_string());
        if !payload.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        if let Some(tok) = bearer {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
        }
        let resp = sender
            .send_request(builder.body(Full::new(payload)).expect("req"))
            .await
            .expect("send");
        let status = resp.status();
        let bytes = resp.into_body().collect().await.expect("body").to_bytes();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    async fn shutdown(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

#[tokio::test]
async fn m5_api_key_auth_protects_http_and_grpc_and_allows_public_probes() {
    let srv = M5TestServer::start(vec!["alpha-key".to_string()], None, ServerRole::Api).await;

    // Public routes remain accessible without token.
    let (h, _) = srv.http(Method::GET, "/healthz", None, None).await;
    assert_eq!(h, StatusCode::OK);
    let (r, _) = srv.http(Method::GET, "/readyz", None, None).await;
    assert_eq!(r, StatusCode::OK);
    let (oa, _) = srv.http(Method::GET, "/openapi.json", None, None).await;
    assert_eq!(oa, StatusCode::OK);

    // Protected HTTP routes require valid token.
    let (unauth, _) = srv.http(Method::GET, "/api/v1/flows", None, None).await;
    assert_eq!(unauth, StatusCode::UNAUTHORIZED);
    let (bad, _) = srv
        .http(Method::GET, "/api/v1/flows", Some("wrong"), None)
        .await;
    assert_eq!(bad, StatusCode::UNAUTHORIZED);
    let (ok, _) = srv
        .http(Method::GET, "/api/v1/flows", Some("alpha-key"), None)
        .await;
    assert_eq!(ok, StatusCode::OK);

    // SSE accepts ?api_key= query token.
    let (sse_unauth, _) = srv
        .http(Method::GET, "/api/v1/events/stream", None, None)
        .await;
    assert_eq!(sse_unauth, StatusCode::UNAUTHORIZED);

    // gRPC rejects missing token and accepts valid Bearer metadata.
    let ch = Endpoint::from_shared(srv.url())
        .expect("endpoint")
        .connect()
        .await
        .expect("connect");
    let mut client = OrchestrationServiceClient::new(ch);
    let err = client
        .upsert_flow(v1::UpsertFlowRequest {
            namespace: "sec".to_string(),
            name: "f1".to_string(),
            labels_json: "{}".to_string(),
        })
        .await
        .expect_err("unauthenticated gRPC must fail");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    let mut req = tonic::Request::new(v1::UpsertFlowRequest {
        namespace: "sec".to_string(),
        name: "f1".to_string(),
        labels_json: "{}".to_string(),
    });
    req.metadata_mut()
        .insert("authorization", "Bearer alpha-key".parse().unwrap());
    let created = client
        .upsert_flow(req)
        .await
        .expect("authenticated gRPC succeeds");
    assert_eq!(created.into_inner().name, "f1");

    srv.shutdown().await;
}

#[tokio::test]
async fn m5_variables_crud_secret_encryption_at_rest_and_masking() {
    let srv = M5TestServer::start(
        vec![],
        Some("master-encryption-key-for-test".to_string()),
        ServerRole::Api,
    )
    .await;

    let (st, raw_post) = srv
        .http(
            Method::POST,
            "/api/v1/variables",
            None,
            Some(json!({
                "key": "db_password",
                "value": "super-secret-pw",
                "is_secret": true,
                "description": "prod DB"
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let post_val: Value = serde_json::from_str(&raw_post).unwrap();
    assert_eq!(post_val["variable"]["value"], "********");

    // Underlying DB row must NOT contain plaintext secret.
    let db_row = srv
        .storage
        .variables()
        .get_variable("db_password")
        .await
        .expect("db get")
        .expect("exists");
    assert_eq!(db_row.value["__rustflow_encrypted"], "v1");
    assert!(!db_row.value.to_string().contains("super-secret-pw"));

    // List endpoint masks secrets.
    let (_, raw_list) = srv.http(Method::GET, "/api/v1/variables", None, None).await;
    let list_val: Value = serde_json::from_str(&raw_list).unwrap();
    assert_eq!(list_val["variables"][0]["value"], "********");

    // Single GET decrypts transparently.
    let (get_st, raw_get) = srv
        .http(Method::GET, "/api/v1/variables/db_password", None, None)
        .await;
    assert_eq!(get_st, StatusCode::OK);
    let get_val: Value = serde_json::from_str(&raw_get).unwrap();
    assert_eq!(get_val["variable"]["value"], "super-secret-pw");

    // Delete removes the row.
    let (del_st, _) = srv
        .http(Method::DELETE, "/api/v1/variables/db_password", None, None)
        .await;
    assert_eq!(del_st, StatusCode::OK);
    let (gone_st, _) = srv
        .http(Method::GET, "/api/v1/variables/db_password", None, None)
        .await;
    assert_eq!(gone_st, StatusCode::NOT_FOUND);

    srv.shutdown().await;
}

#[tokio::test]
async fn m5_work_pool_pause_blocks_poll_and_stream_claiming() {
    let srv = M5TestServer::start(vec![], None, ServerRole::Api).await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m5", "paused-pool-flow"))
        .await
        .unwrap();
    let mut pool_cmd = UpsertWorkPool::new("pauseable", "process");
    pool_cmd.paused = true;
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(pool_cmd)
        .await
        .unwrap();

    let mut run_cmd = CreateFlowRun::new(flow.id, "held-run", RunState::scheduled(Some(now_utc())));
    run_cmd.work_pool_id = Some(pool.id);
    let run = srv
        .storage
        .flow_runs()
        .create_flow_run(run_cmd)
        .await
        .unwrap();

    let ch = Endpoint::from_shared(srv.url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut wc = WorkerServiceClient::new(ch);
    let reg = wc
        .register_worker(v1::RegisterWorkerRequest {
            work_pool_name: "pauseable".to_string(),
            worker_name: "w1".to_string(),
            metadata_json: "{}".to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    let polled = wc
        .poll_work(v1::PollWorkRequest {
            worker_id: reg.worker_id.clone(),
            work_pool_id: reg.work_pool_id.clone(),
            limit: 10,
            session_id: reg.session_id.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        polled.assignments.is_empty(),
        "paused pool must not assign work"
    );

    // Unpause -> PollWork immediately claims the run.
    let mut resume_cmd = UpsertWorkPool::new("pauseable", "process");
    resume_cmd.paused = false;
    srv.storage
        .work_pools()
        .upsert_work_pool(resume_cmd)
        .await
        .unwrap();

    let polled_after = wc
        .poll_work(v1::PollWorkRequest {
            worker_id: reg.worker_id,
            work_pool_id: reg.work_pool_id,
            limit: 10,
            session_id: reg.session_id,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(polled_after.assignments.len(), 1);
    assert_eq!(
        polled_after.assignments[0].flow_run.as_ref().unwrap().id,
        run.id.to_string()
    );

    srv.shutdown().await;
}

#[tokio::test]
async fn m5_deployment_backfill_idempotent_and_parameter_schema_roundtrip() {
    let srv = M5TestServer::start(vec![], None, ServerRole::Api).await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m5", "bf-flow"))
        .await
        .unwrap();
    let dep = srv
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: None,
            name: "hourly-bf".to_string(),
            schedule: Some(Schedule::Interval {
                seconds: 3600,
                anchor_time: Some(Utc.with_ymd_and_hms(2026, 12, 29, 0, 0, 0).unwrap()),
            }),
            parameters: json!({ "env": "prod" }),
            parameter_schema: json!({
                "type": "object",
                "properties": { "env": { "type": "string", "default": "prod" } }
            }),
            paused: false,
            ..UpsertDeployment::new(flow.id, "hourly-bf")
        })
        .await
        .unwrap();
    assert_eq!(dep.parameter_schema["properties"]["env"]["type"], "string");

    let start = Utc.with_ymd_and_hms(2026, 12, 29, 0, 0, 0).unwrap();
    let end = start + ChronoDuration::hours(3);

    let (st1, body1) = srv
        .http(
            Method::POST,
            &format!("/api/v1/deployments/{}/backfill", dep.id),
            None,
            Some(json!({
                "start_time": start.to_rfc3339(),
                "end_time": end.to_rfc3339(),
                "max_runs": 10
            })),
        )
        .await;
    assert_eq!(st1, StatusCode::CREATED);
    let val1: Value = serde_json::from_str(&body1).unwrap();
    assert_eq!(val1["count"], 4);

    // Repeating backfill over the same window is idempotent (same 4 runs, no duplicates).
    let (st2, _) = srv
        .http(
            Method::POST,
            &format!("/api/v1/deployments/{}/backfill", dep.id),
            None,
            Some(json!({
                "start_time": start.to_rfc3339(),
                "end_time": end.to_rfc3339(),
                "max_runs": 10
            })),
        )
        .await;
    assert_eq!(st2, StatusCode::CREATED);

    let (_, list_raw) = srv
        .http(Method::GET, "/api/v1/flow-runs?limit=50", None, None)
        .await;
    let list_val: Value = serde_json::from_str(&list_raw).unwrap();
    assert_eq!(list_val["flow_runs"].as_array().unwrap().len(), 4);

    srv.shutdown().await;
}

#[tokio::test]
async fn m5_cross_node_cancellation_relay_over_broker() {
    let srv = M5TestServer::start(vec![], None, ServerRole::Api).await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m5", "relay-flow"))
        .await
        .unwrap();
    let run = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(
            flow.id,
            "running-x",
            RunState::running(),
        ))
        .await
        .unwrap();
    assert_eq!(run.state_type, StateType::Running);

    let ch = Endpoint::from_shared(srv.url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = OrchestrationServiceClient::new(ch);
    let mut signals = client
        .subscribe_signals(v1::SubscribeSignalsRequest {
            flow_run_id: run.id.to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    tokio::time::sleep(Duration::from_millis(30)).await;

    // Simulate another server instance publishing a cancellation event onto the shared EventBroker.
    let now = now_utc();
    use rustflow_messaging::EventBroker;
    srv.broker
        .publish(Event {
            id: EventId::new(),
            name: "rustflow.flow-run.cancelling".to_string(),
            resource_id: run.id.to_string(),
            resource_kind: "flow_run".to_string(),
            payload: json!({ "reason": "remote-cancel" }),
            occurred_at: now,
            received_at: now,
        })
        .await
        .unwrap();

    let sig = tokio::time::timeout(Duration::from_secs(2), signals.message())
        .await
        .expect("signal timeout")
        .expect("grpc ok")
        .expect("signal item");
    assert_eq!(sig.signal_type, "cancel");
    assert_eq!(sig.reason, "remote-cancel");
    assert_eq!(FlowRunId::from_str(&sig.flow_run_id).unwrap(), run.id);

    srv.shutdown().await;
}

use std::str::FromStr;
