//! Real M3 end-to-end tests covering:
//! 1. Reactive automation triggering both a deployment run and a live HTTP webhook.
//! 2. Proactive SLA automation firing on timeout (`DelayQueue`) and disarming on expected event.
//! 3. Proactive timer recovery from persisted `automation_buckets` after simulated restart.
//! 4. Single-port multiplexing of embedded Web UI (`GET /`), Prometheus `/metrics`,
//!    SSE (`GET /api/v1/events/stream`), and gRPC `EventService` (`IngestEvents` / `SubscribeEvents`).

use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use axum::routing::post;
use axum::{Json, Router};
use chrono::Duration as ChronoDuration;
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{
    ActionSpec, AutomationBucket, CreateFlowRun, FlowRunId, RunState, StateType, TriggerSpec,
    UpsertAutomation, UpsertDeployment, UpsertFlow, UpsertWorkPool, now_utc,
};
use rustflow_events::{AutomationEngine, DefaultActionExecutor};
use rustflow_proto::v1;
use rustflow_proto::v1::event_service_client::EventServiceClient;
use rustflow_proto::v1::orchestration_service_client::OrchestrationServiceClient;
use rustflow_server::ServerState;
use rustflow_storage::{SqliteStorage, StorageBackend};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;

struct M3TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl M3TestServer {
    async fn start() -> Self {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_m3.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&db_path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );

        let state = ServerState::new(storage).with_allow_private_webhooks(true);
        Self::with_state(temp_dir, state).await
    }

    async fn with_state(temp_dir: TempDir, state: ServerState) -> Self {
        let storage = state.storage.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let shutdown = CancellationToken::new();
        let task_shutdown = shutdown.clone();
        let task = tokio::spawn(async move {
            rustflow_server::serve(listener, state, task_shutdown)
                .await
                .expect("server exited cleanly");
        });

        // Allow background AutomationEngine to subscribe before returning.
        tokio::time::sleep(Duration::from_millis(40)).await;

        Self {
            _temp_dir: temp_dir,
            addr,
            storage,
            shutdown,
            task,
        }
    }

    fn api_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn http_raw(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, String, String) {
        self.http_with_headers(method, path, body, &[]).await
    }

    async fn http_with_headers(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        headers: &[(&str, &str)],
    ) -> (StatusCode, String, String) {
        let stream = TcpStream::connect(self.addr).await.expect("tcp connect");
        let io = TokioIo::new(stream);
        let (mut sender, conn) = http1::handshake(io).await.expect("http1 handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let payload = body
            .map(|v| Bytes::from(serde_json::to_vec(&v).expect("encode json")))
            .unwrap_or_default();

        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header(http::header::HOST, self.addr.to_string());
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        if !payload.is_empty() {
            builder = builder.header(http::header::CONTENT_TYPE, "application/json");
        }
        let req = builder.body(Full::new(payload)).expect("build request");
        let resp = sender.send_request(req).await.expect("send request");
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let bytes = resp.into_body().collect().await.expect("body").to_bytes();
        (
            status,
            content_type,
            String::from_utf8_lossy(&bytes).into_owned(),
        )
    }

    async fn http_json(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let (status, _, text) = self.http_raw(method, path, body).await;
        let val = serde_json::from_str(&text)
            .unwrap_or_else(|err| panic!("invalid JSON response ({status}): {text} ({err})"));
        (status, val)
    }

    async fn shutdown(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

struct WebhookReceiver {
    url: String,
    received: Arc<Mutex<Vec<Value>>>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl WebhookReceiver {
    async fn start() -> Self {
        let received = Arc::new(Mutex::new(Vec::new()));
        let store = received.clone();
        let app = Router::new().route(
            "/hook",
            post(move |Json(payload): Json<Value>| {
                let store = store.clone();
                async move {
                    store.lock().await.push(payload);
                    StatusCode::OK
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind hook");
        let addr = listener.local_addr().expect("hook addr");
        let shutdown = CancellationToken::new();
        let cancel = shutdown.clone();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(cancel.cancelled_owned())
                .await;
        });

        Self {
            url: format!("http://{addr}/hook"),
            received,
            shutdown,
            task,
        }
    }

    async fn shutdown(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

#[tokio::test]
async fn m3_reactive_automation_triggers_deployment_and_webhook() {
    let srv = M3TestServer::start().await;
    let hook = WebhookReceiver::start().await;

    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m3", "downstream-flow"))
        .await
        .expect("upsert flow");
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("m3-pool", "process"))
        .await
        .expect("upsert pool");
    let dep = srv
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "reactive-target".to_string(),
            schedule: None,
            parameters: json!({ "source": "automation" }),
            parameter_schema: json!({}),
            paused: false,
            ..UpsertDeployment::new(flow.id, "reactive-target")
        })
        .await
        .expect("upsert deployment");

    let (status, _) = srv
        .http_json(
            Method::POST,
            "/api/v1/automations",
            Some(json!({
                "name": "deploy-on-two-webhooks",
                "enabled": true,
                "trigger": {
                    "kind": "reactive",
                    "event_name_prefix": "rustflow.webhook.deploy-trigger",
                    "threshold": 2,
                    "within_ms": 10000
                },
                "actions": [
                    {
                        "kind": "trigger_deployment",
                        "deployment_id": dep.id,
                        "name_prefix": "auto-triggered"
                    },
                    {
                        "kind": "webhook",
                        "url": hook.url,
                        "headers": { "x-rustflow-test": "m3" }
                    }
                ]
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);

    // First webhook must NOT fire yet (threshold = 2).
    let (s1, _) = srv
        .http_json(
            Method::POST,
            "/webhooks/deploy-trigger",
            Some(json!({ "seq": 1 })),
        )
        .await;
    assert_eq!(s1, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(hook.received.lock().await.is_empty());

    // Second webhook hits threshold -> triggers deployment run + webhook POST.
    let (s2, _) = srv
        .http_json(
            Method::POST,
            "/webhooks/deploy-trigger",
            Some(json!({ "seq": 2 })),
        )
        .await;
    assert_eq!(s2, StatusCode::ACCEPTED);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if !hook.received.lock().await.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "webhook was not delivered after reaching reactive threshold"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let payloads = hook.received.lock().await;
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0]["automation_name"], "deploy-on-two-webhooks");
    assert_eq!(payloads[0]["trigger_kind"], "reactive");
    assert_eq!(payloads[0]["event"]["payload"]["seq"], 2);
    drop(payloads);

    let (_, runs_json) = srv.http_json(Method::GET, "/api/v1/flow-runs", None).await;
    let runs = runs_json["flow_runs"].as_array().expect("flow_runs array");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["state_type"], "scheduled");
    assert_eq!(runs[0]["deployment_id"], dep.id.to_string());
    assert_eq!(runs[0]["parameters"]["source"], "automation");

    let (m_status, _, metrics_text) = srv.http_raw(Method::GET, "/metrics", None).await;
    assert_eq!(m_status, StatusCode::OK);
    assert!(metrics_text.contains("rustflow_webhook_requests_total 2"));
    assert!(metrics_text.contains("rustflow_events_ingested_total 2"));
    assert!(metrics_text.contains("rustflow_automations_triggered_total 1"));

    hook.shutdown().await;
    srv.shutdown().await;
}

#[tokio::test]
async fn concurrent_backfills_announce_each_slot_once() {
    let srv = M3TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("ns", "backfill"))
        .await
        .unwrap();
    let start = now_utc() - ChronoDuration::hours(1);
    let dep = srv
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            schedule: Some(rustflow_core::Schedule::Interval {
                seconds: 60,
                anchor_time: Some(start),
            }),
            paused: true,
            ..UpsertDeployment::new(flow.id, "backfill")
        })
        .await
        .unwrap();
    let path = format!("/api/v1/deployments/{}/backfill", dep.id);
    let body = json!({"start_time": start, "end_time": start + ChronoDuration::seconds(121)});
    let submit = || srv.http_json(Method::POST, &path, Some(body.clone()));
    let (one, two, three, four) = tokio::join!(submit(), submit(), submit(), submit());
    let mut ids = Vec::new();
    for (status, result) in [one, two, three, four, submit().await] {
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(result["count"], 3);
        let returned: Vec<_> = result["flow_runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|run| run["id"].as_str().unwrap().to_string())
            .collect();
        if ids.is_empty() {
            ids = returned;
        } else {
            assert_eq!(ids, returned);
        }
    }
    for id in ids {
        let events = srv
            .storage
            .events()
            .list_events(
                &rustflow_core::EventFilter {
                    resource_id: Some(id),
                    ..Default::default()
                },
                rustflow_core::Pagination::new(20, 0),
            )
            .await
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload["backfill"], true);
    }
    let (_, _, metrics) = srv.http_raw(Method::GET, "/metrics", None).await;
    assert!(
        metrics
            .lines()
            .any(|line| line == "rustflow_flow_runs_created_total 3")
    );
    srv.shutdown().await;
}

#[tokio::test]
async fn m3_proactive_sla_automation_fires_on_timeout_and_disarms_on_completion() {
    let srv = M3TestServer::start().await;
    let hook = WebhookReceiver::start().await;

    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m3", "sla-flow"))
        .await
        .expect("upsert flow");

    srv.storage
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "flow-sla-350ms".to_string(),
            enabled: true,
            trigger: TriggerSpec::Proactive {
                after_event_prefix: "rustflow.flow-run.running".to_string(),
                expect_event_prefix: "rustflow.flow-run.completed".to_string(),
                resource_kind: Some("flow_run".to_string()),
                within_ms: 350,
            },
            actions: vec![
                ActionSpec::CancelFlowRun {
                    flow_run_id: None,
                    reason: Some("SLA exceeded 350ms".to_string()),
                },
                ActionSpec::Webhook {
                    url: hook.url.clone(),
                    headers: std::collections::HashMap::new(),
                },
            ],
        })
        .await
        .expect("upsert proactive automation");

    let channel = Endpoint::from_shared(srv.api_url())
        .expect("endpoint")
        .connect()
        .await
        .expect("grpc connect");
    let mut client = OrchestrationServiceClient::new(channel);

    // Run A: starts Running, finishes Completed in ~50ms -> disarmed.
    let run_a = client
        .create_flow_run(v1::CreateFlowRunRequest {
            flow_id: flow.id.to_string(),
            name: "fast-run".to_string(),
            initial_state: Some(RunState::pending().into()),
            ..Default::default()
        })
        .await
        .expect("create run a")
        .into_inner();
    let run_a_id = run_a.id.clone();

    let resp = client
        .propose_flow_run_state(v1::ProposeFlowRunStateRequest {
            flow_run_id: run_a_id.clone(),
            expected_version: 1,
            state: Some(RunState::running().into()),
            reason: None,
        })
        .await
        .expect("run a running")
        .into_inner();
    tokio::time::sleep(Duration::from_millis(50)).await;
    client
        .propose_flow_run_state(v1::ProposeFlowRunStateRequest {
            flow_run_id: run_a_id.clone(),
            expected_version: resp.new_version,
            state: Some(RunState::completed().into()),
            reason: None,
        })
        .await
        .expect("run a completed");

    // Run B: starts Running and stalls -> proactively cancelled + webhook fired.
    let run_b = client
        .create_flow_run(v1::CreateFlowRunRequest {
            flow_id: flow.id.to_string(),
            name: "stalled-run".to_string(),
            initial_state: Some(RunState::pending().into()),
            ..Default::default()
        })
        .await
        .expect("create run b")
        .into_inner();
    let run_b_id = run_b.id.clone();

    client
        .propose_flow_run_state(v1::ProposeFlowRunStateRequest {
            flow_run_id: run_b_id.clone(),
            expected_version: 1,
            state: Some(RunState::running().into()),
            reason: None,
        })
        .await
        .expect("run b running");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if !hook.received.lock().await.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "proactive SLA webhook never fired for stalled run"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Extra wait confirms Run A never fires belatedly.
    tokio::time::sleep(Duration::from_millis(250)).await;

    let payloads = hook.received.lock().await;
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0]["trigger_kind"], "proactive");
    assert_eq!(payloads[0]["resource_id"], run_b_id);
    drop(payloads);

    let after_a = srv
        .storage
        .flow_runs()
        .get_flow_run(FlowRunId::from_str(&run_a_id).unwrap())
        .await
        .expect("get run a");
    assert_eq!(after_a.state_type, StateType::Completed);

    let after_b = srv
        .storage
        .flow_runs()
        .get_flow_run(FlowRunId::from_str(&run_b_id).unwrap())
        .await
        .expect("get run b");
    assert_eq!(after_b.state_type, StateType::Cancelling);

    hook.shutdown().await;
    srv.shutdown().await;
}

#[tokio::test]
async fn m3_proactive_bucket_crash_recovery() {
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path().join("recovery.db");
    let storage: Arc<dyn StorageBackend> = Arc::new(
        SqliteStorage::connect(&db_path, 4, 5_000, true)
            .await
            .expect("sqlite wal"),
    );
    let hook = WebhookReceiver::start().await;

    let flow = storage
        .flows()
        .upsert_flow(UpsertFlow::new("m3", "recovery-flow"))
        .await
        .expect("flow");
    let stalled = storage
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(
            flow.id,
            "pre-crash-run",
            RunState::running(),
        ))
        .await
        .expect("flow run");

    let auto = storage
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "recover-sla".to_string(),
            enabled: true,
            trigger: TriggerSpec::Proactive {
                after_event_prefix: "rustflow.flow-run.running".to_string(),
                expect_event_prefix: "rustflow.flow-run.completed".to_string(),
                resource_kind: Some("flow_run".to_string()),
                within_ms: 5_000,
            },
            actions: vec![ActionSpec::Webhook {
                url: hook.url.clone(),
                headers: std::collections::HashMap::new(),
            }],
        })
        .await
        .expect("automation");

    // Persist an unfired bucket directly in DB to simulate a restart mid-window.
    let now = now_utc();
    storage
        .automations()
        .upsert_bucket(&AutomationBucket {
            automation_id: auto.id,
            bucket_key: format!("proactive:{}", stalled.id),
            count: 1,
            window_start: now - ChronoDuration::milliseconds(1_000),
            window_end: now + ChronoDuration::milliseconds(150),
            triggered_at: None,
        })
        .await
        .expect("persist pending bucket");

    let broker = Arc::new(rustflow_messaging::InMemoryBroker::new(32));
    let executor =
        Arc::new(DefaultActionExecutor::new(storage.clone()).with_allow_private_networks(true));
    let engine = AutomationEngine::new(storage, broker, executor);
    let shutdown = CancellationToken::new();
    let handle = tokio::spawn(engine.run(shutdown.child_token()));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if !hook.received.lock().await.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "recovered proactive timer did not fire"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let payloads = hook.received.lock().await;
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0]["resource_id"], stalled.id.to_string());
    drop(payloads);

    shutdown.cancel();
    handle.await.expect("join").expect("engine ok");
    hook.shutdown().await;
}

#[tokio::test]
async fn m3_single_port_grpc_event_service_sse_metrics_and_web_ui() {
    let srv = M3TestServer::start().await;

    // 1. Embedded Web UI on GET / and modular static assets
    let (ui_status, ui_ct, ui_html) = srv.http_raw(Method::GET, "/", None).await;
    assert_eq!(ui_status, StatusCode::OK);
    assert!(
        ui_ct.contains("text/html"),
        "unexpected content-type: {ui_ct}"
    );
    assert!(ui_html.contains("rustflow"));
    assert!(ui_html.contains("/assets/app.css"));
    assert!(ui_html.contains("/assets/app.js"));
    assert!(ui_html.contains("/api/v1/events/stream"));

    let (css_status, css_ct, css_body) = srv.http_raw(Method::GET, "/assets/app.css", None).await;
    assert_eq!(css_status, StatusCode::OK);
    assert!(
        css_ct.contains("text/css"),
        "unexpected css content-type: {css_ct}"
    );
    assert!(!css_body.is_empty());

    let (js_status, js_ct, js_body) = srv.http_raw(Method::GET, "/assets/app.js", None).await;
    assert_eq!(js_status, StatusCode::OK);
    assert!(
        js_ct.contains("javascript"),
        "unexpected js content-type: {js_ct}"
    );
    assert!(!js_body.is_empty());

    // 1a. Built-in OpenAPI 3.1.0 spec and interactive zero-CDN API explorer
    let (oa_status, oa_ct, oa_body) = srv.http_raw(Method::GET, "/openapi.json", None).await;
    assert_eq!(oa_status, StatusCode::OK);
    assert!(
        oa_ct.contains("application/json"),
        "unexpected openapi content-type: {oa_ct}"
    );
    let oa_json: Value = serde_json::from_str(&oa_body).expect("valid openapi json");
    assert_eq!(oa_json["openapi"], "3.1.0");
    assert!(oa_json["paths"]["/api/v1/flow-runs"].is_object());
    assert!(oa_json["paths"]["/api/v1/concurrency-limits"].is_object());
    assert!(oa_json["paths"]["/api/v1/events/stream"].is_object());
    assert!(oa_json["paths"]["/webhooks/{slug}"].is_object());
    assert!(oa_json["components"]["schemas"]["StateType"].is_object());

    let (docs_status, docs_ct, docs_html) = srv.http_raw(Method::GET, "/docs", None).await;
    assert_eq!(docs_status, StatusCode::OK);
    assert!(
        docs_ct.contains("text/html"),
        "unexpected docs content-type: {docs_ct}"
    );
    assert!(docs_html.contains("/openapi.json"));

    // 1b. Concurrency limits upsert + list endpoint
    let (up_status, up_json) = srv
        .http_json(
            Method::POST,
            "/api/v1/concurrency-limits",
            Some(json!({
                "tag": "ui-gpu-pool",
                "max_slots": 6,
                "slot_decay_per_second": 0.5,
                "active": true
            })),
        )
        .await;
    assert_eq!(up_status, StatusCode::OK);
    assert_eq!(up_json["limit"]["tag"], "ui-gpu-pool");
    assert_eq!(up_json["limit"]["max_slots"], 6);

    let (lim_status, lim_json) = srv
        .http_json(Method::GET, "/api/v1/concurrency-limits", None)
        .await;
    assert_eq!(lim_status, StatusCode::OK);
    let limits = lim_json["limits"].as_array().expect("limits array");
    assert_eq!(limits.len(), 1);
    assert_eq!(limits[0]["tag"], "ui-gpu-pool");
    assert_eq!(limits[0]["max_slots"], 6);
    assert_eq!(limits[0]["active_slots"], 0);
    assert_eq!(limits[0]["active"], true);

    // 2. Prometheus metrics endpoint on GET /metrics
    let (m_status, m_ct, m_body) = srv.http_raw(Method::GET, "/metrics", None).await;
    for metric in [
        "rustflow_db_pool_size",
        "rustflow_db_pool_idle",
        "rustflow_db_pool_max",
    ] {
        assert!(m_body.lines().any(|line| {
            line.starts_with(metric)
                && line
                    .split_whitespace()
                    .nth(1)
                    .is_some_and(|n| n.parse::<usize>().is_ok())
        }));
    }
    assert_eq!(m_status, StatusCode::OK);
    assert!(
        m_ct.contains("text/plain"),
        "unexpected content-type: {m_ct}"
    );
    assert!(m_body.contains("# TYPE rustflow_events_ingested_total counter"));

    // 3. Connect SSE stream on GET /api/v1/events/stream
    let sse_stream = TcpStream::connect(srv.addr).await.expect("sse tcp connect");
    let sse_io = TokioIo::new(sse_stream);
    let (mut sse_sender, sse_conn) = http1::handshake(sse_io).await.expect("sse handshake");
    tokio::spawn(async move {
        let _ = sse_conn.await;
    });
    let sse_req = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/events/stream?name_prefix=custom.order")
        .header(http::header::HOST, srv.addr.to_string())
        .body(Full::new(Bytes::new()))
        .expect("sse req");
    let mut sse_resp = sse_sender.send_request(sse_req).await.expect("sse send");
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let sse_ct = sse_resp
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        sse_ct.contains("text/event-stream"),
        "unexpected sse ct: {sse_ct}"
    );

    // 4. Connect gRPC EventServiceClient on the exact same port.
    let channel = Endpoint::from_shared(srv.api_url())
        .expect("endpoint")
        .connect()
        .await
        .expect("grpc connect");
    let mut event_client = EventServiceClient::new(channel);
    let mut grpc_sub = event_client
        .subscribe_events(v1::SubscribeEventsRequest {
            event_name_prefixes: vec!["custom.order".to_string()],
            resource_kinds: vec!["order".to_string()],
        })
        .await
        .expect("subscribe events")
        .into_inner();

    // Small pause ensures both subscribers have registered on the broker.
    tokio::time::sleep(Duration::from_millis(30)).await;

    // 5. Ingest one matching event and one filtered-out event via gRPC.
    let ingest_resp = event_client
        .ingest_events(v1::IngestEventsRequest {
            events: vec![
                v1::EventMessage {
                    id: String::new(),
                    name: "other.ignored".to_string(),
                    resource_id: "x-1".to_string(),
                    resource_kind: "misc".to_string(),
                    payload_json: r#"{"ignore":true}"#.to_string(),
                    occurred_at: None,
                    received_at: None,
                },
                v1::EventMessage {
                    id: String::new(),
                    name: "custom.order.created".to_string(),
                    resource_id: "ord-42".to_string(),
                    resource_kind: "order".to_string(),
                    payload_json: r#"{"total":99}"#.to_string(),
                    occurred_at: None,
                    received_at: None,
                },
            ],
        })
        .await
        .expect("ingest events")
        .into_inner();
    assert_eq!(ingest_resp.accepted, 2);

    // gRPC subscriber receives only `custom.order.created`.
    let grpc_ev = tokio::time::timeout(Duration::from_secs(3), grpc_sub.message())
        .await
        .expect("grpc sub timeout")
        .expect("grpc status")
        .expect("event item");
    assert_eq!(grpc_ev.name, "custom.order.created");
    assert_eq!(grpc_ev.resource_id, "ord-42");

    // SSE stream receives `custom.order.created`.
    let sse_chunk = tokio::time::timeout(Duration::from_secs(3), async {
        let mut buf = String::new();
        while let Some(frame) = sse_resp.body_mut().frame().await {
            if let Ok(data) = frame.expect("frame").into_data() {
                buf.push_str(&String::from_utf8_lossy(&data));
                if buf.contains("custom.order.created") {
                    break;
                }
            }
        }
        buf
    })
    .await
    .expect("sse timeout");
    assert!(sse_chunk.contains("custom.order.created"));
    assert!(sse_chunk.contains("ord-42"));
    assert!(!sse_chunk.contains("other.ignored"));

    // Historical HTTP filter returns only the matching event.
    let (h_status, h_json) = srv
        .http_json(Method::GET, "/api/v1/events?name_prefix=custom.order", None)
        .await;
    assert_eq!(h_status, StatusCode::OK);
    let list = h_json["events"].as_array().expect("events array");
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["name"], "custom.order.created");
    assert_eq!(list[0]["payload"]["total"], 99);

    // Close streaming clients before awaiting server graceful shutdown.
    drop(sse_resp);
    drop(sse_sender);
    drop(grpc_sub);
    drop(event_client);

    tokio::time::timeout(Duration::from_secs(5), srv.shutdown())
        .await
        .expect("server graceful shutdown timed out");
}

#[tokio::test]
async fn m4_graceful_shutdown_drains_open_sse_and_grpc_streams() {
    let srv = M3TestServer::start().await;

    // Keep an SSE stream open.
    let sse_stream = TcpStream::connect(srv.addr).await.expect("sse tcp connect");
    let sse_io = TokioIo::new(sse_stream);
    let (mut sse_sender, sse_conn) = http1::handshake(sse_io).await.expect("sse handshake");
    tokio::spawn(async move {
        let _ = sse_conn.await;
    });
    let sse_req = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/events/stream")
        .header(http::header::HOST, srv.addr.to_string())
        .body(Full::new(Bytes::new()))
        .expect("sse req");
    let _sse_resp = sse_sender.send_request(sse_req).await.expect("sse send");

    // Keep a gRPC SubscribeEvents stream open.
    let channel = Endpoint::from_shared(srv.api_url())
        .expect("endpoint")
        .connect()
        .await
        .expect("grpc connect");
    let mut event_client = EventServiceClient::new(channel);
    let _grpc_sub = event_client
        .subscribe_events(v1::SubscribeEventsRequest {
            event_name_prefixes: vec![],
            resource_kinds: vec![],
        })
        .await
        .expect("subscribe events")
        .into_inner();

    tokio::time::sleep(Duration::from_millis(30)).await;

    // Intentionally do NOT drop `_sse_resp` or `_grpc_sub`: server shutdown must still finish promptly.
    tokio::time::timeout(Duration::from_secs(2), srv.shutdown())
        .await
        .expect("server failed to drain open SSE and gRPC streams during graceful shutdown");
}

#[tokio::test]
async fn idempotent_create_emits_one_event_and_counts_one_run() {
    let srv = M3TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("ns", "replay"))
        .await
        .unwrap();
    let mut client = OrchestrationServiceClient::connect(srv.api_url())
        .await
        .unwrap();
    let request = v1::CreateFlowRunRequest {
        flow_id: flow.id.to_string(),
        name: "retry".into(),
        parameters_json: "{}".into(),
        idempotency_key: Some("replayed-request".into()),
        ..Default::default()
    };
    let first = client
        .create_flow_run(request.clone())
        .await
        .unwrap()
        .into_inner();
    // The server must return the existing run without re-emitting a lifecycle event.
    let again = client.create_flow_run(request).await.unwrap().into_inner();
    assert_eq!(first.id, again.id);
    let events = srv
        .storage
        .events()
        .list_events(
            &rustflow_core::EventFilter {
                resource_id: Some(first.id),
                resource_kind: Some("flow_run".to_string()),
                ..Default::default()
            },
            rustflow_core::Pagination::new(10, 0),
        )
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "rustflow.flow-run.pending");
    let (_, _, metrics) = srv.http_raw(Method::GET, "/metrics", None).await;
    assert!(
        metrics
            .lines()
            .any(|line| line == "rustflow_flow_runs_created_total 1")
    );
    drop(client);
    srv.shutdown().await;
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL and Redis test instance"]
async fn redis_publish_failure_is_visible() {
    let db = std::env::var("RUSTFLOW_TEST_POSTGRES_URL").unwrap();
    let redis_url = std::env::var("RUSTFLOW_TEST_REDIS_URL").unwrap();
    let storage = Arc::new(
        rustflow_storage::PostgresStorage::connect(&db, 6, 1, 5, true)
            .await
            .unwrap(),
    );
    let prefix = format!("rf:{}", uuid::Uuid::now_v7());
    let broker = rustflow_messaging::RedisStreamsBroker::connect(&redis_url, &prefix)
        .await
        .unwrap();
    let key = broker.stream_key().to_owned();
    let mut conn = redis::Client::open(redis_url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    // Reject XADD deterministically without changing any server-wide Redis settings.
    redis::cmd("SET")
        .arg(&key)
        .arg("wrong-type")
        .arg("EX")
        .arg(60)
        .query_async::<()>(&mut conn)
        .await
        .unwrap();
    let state = ServerState::new(storage)
        .with_broker(Arc::new(broker))
        .with_background_services(false);
    let server = M3TestServer::with_state(TempDir::new().unwrap(), state).await;
    let (status, body) = server
        .http_json(Method::POST, "/webhooks/incident", Some(json!({"n":2})))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let pool = sqlx::PgPool::connect(&db).await.unwrap();
    let persisted: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM events WHERE id::text=$1)")
            .bind(body["event"]["id"].as_str().unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(persisted);
    tokio::time::timeout(Duration::from_secs(5), async {
        while server.http_json(Method::GET, "/healthz", None).await.1["status"] != "degraded" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("publication fails and is scheduled for retry");
    assert_eq!(
        server.http_json(Method::GET, "/livez", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        server.http_json(Method::GET, "/readyz", None).await.0,
        StatusCode::OK
    );
    assert_eq!(
        server.http_json(Method::GET, "/healthz", None).await.1["status"],
        "degraded"
    );
    assert!(
        server
            .http_raw(Method::GET, "/metrics", None)
            .await
            .2
            .lines()
            .any(
                |line| line.starts_with("rustflow_event_publish_failures_total ")
                    && !line.ends_with(" 0")
            )
    );
    server.shutdown().await;
    let broker = rustflow_messaging::RedisStreamsBroker::connect(&redis_url, &prefix)
        .await
        .unwrap();
    let storage = Arc::new(
        rustflow_storage::PostgresStorage::connect(&db, 6, 1, 5, true)
            .await
            .unwrap(),
    );
    redis::cmd("DEL")
        .arg(&key)
        .query_async::<i64>(&mut conn)
        .await
        .unwrap();
    let server = M3TestServer::with_state(
        TempDir::new().unwrap(),
        ServerState::new(storage).with_broker(Arc::new(broker)),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let remaining: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM delivery_jobs WHERE job_id=$1")
                    .bind(body["event"]["id"].as_str().unwrap())
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if remaining == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("both delivery records completed after restart");
    let entries: redis::streams::StreamRangeReply = redis::cmd("XRANGE")
        .arg(&key)
        .arg("-")
        .arg("+")
        .query_async(&mut conn)
        .await
        .unwrap();
    assert!(entries.ids.iter().any(|e| e.map.values().any(|v| {
        redis::from_redis_value::<String>(v.clone())
            .is_ok_and(|s| s.contains(body["event"]["id"].as_str().unwrap()))
    })));
    server.shutdown().await;
    redis::cmd("DEL")
        .arg(&key)
        .query_async::<i64>(&mut conn)
        .await
        .unwrap();
}

#[tokio::test]
async fn retry_uses_original_action_key_and_keeps_siblings_in_order() {
    let srv = M3TestServer::start().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let app = Router::new().route(
        "/receive",
        post(move |headers: http::HeaderMap| {
            let tx = tx.clone();
            let first = first.clone();
            async move {
                let key = headers["idempotency-key"].to_str().unwrap().to_owned();
                tx.send(key).await.unwrap();
                if first.swap(false, std::sync::atomic::Ordering::Relaxed) {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::OK
                }
            }
        }),
    );
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let action = json!({"kind":"webhook","url":format!("http://{addr}/receive")});
    let (status,_) = srv.http_json(Method::POST,"/api/v1/automations",Some(json!({
        "name":"two-actions","enabled":true,
        "trigger":{"kind":"reactive","event_name_prefix":"rustflow.webhook.retry-test","threshold":1,"within_ms":10000},
        "actions":[action,action]
    }))).await;
    assert_eq!(status, StatusCode::OK);
    let (status, saved) = srv
        .http_json(Method::POST, "/webhooks/retry-test", Some(json!({})))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(10), async {
        let first = rx.recv().await.unwrap();
        assert!(first.contains(saved["event"]["id"].as_str().unwrap()));
        assert_eq!(first, rx.recv().await.unwrap());
        let next = rx.recv().await.unwrap();
        assert_ne!(next, first);
        assert!(next.ends_with(":1"));
        while srv
            .storage
            .events()
            .queue_depth(rustflow_storage::Lane::Action)
            .await
            .unwrap()
            .pending
            != 0
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("one retry, then the next action");
    assert!(rx.try_recv().is_err());
    srv.shutdown().await;
    task.abort();
}

#[tokio::test]
async fn dead_letters_require_global_admin_and_replay_one_generation() {
    use rustflow_core::{Event, EventId, Role, ScopedApiKeyConfig};
    use rustflow_storage::Lane;
    let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
    let now = now_utc();
    let e = Event {
        id: EventId::new(),
        name: "incident".into(),
        resource_kind: "test".into(),
        resource_id: "0".into(),
        payload: json!({"private":"never-in-diagnostics"}),
        occurred_at: now,
        received_at: now,
    };
    storage
        .events()
        .insert_events_batch(std::slice::from_ref(&e))
        .await
        .unwrap();
    let job = storage
        .events()
        .claim_jobs(Lane::Evaluate, now.timestamp_millis() + 5000, 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    storage
        .events()
        .retry_job(&job, 0, "evaluation failed", true)
        .await
        .unwrap();
    let state = ServerState::new(storage)
        .with_background_services(false)
        .with_api_keys(vec!["global".into()])
        .with_scoped_keys(vec![
            ScopedApiKeyConfig {
                name: "scoped".into(),
                key: "scoped".into(),
                workspace: "default".into(),
                role: Role::Admin,
            },
            ScopedApiKeyConfig {
                name: "ops".into(),
                key: "ops".into(),
                workspace: "*".into(),
                role: Role::Operator,
            },
        ]);
    let srv = M3TestServer::with_state(TempDir::new().unwrap(), state).await;
    let path = "/api/v1/deliveries";
    let api = "/api/v1/deliveries/replay";
    let request = json!({"kind":"evaluate","job_id":e.id,"replays":0,"reason":"checked target"});
    for key in ["Bearer scoped", "Bearer ops"] {
        let headers = [("authorization", key)];
        assert_eq!(
            srv.http_with_headers(Method::GET, path, None, &headers)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            srv.http_with_headers(Method::POST, api, Some(request.clone()), &headers)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
    }
    let headers = [("authorization", "Bearer global")];
    let (status, _, text) = srv
        .http_with_headers(Method::GET, path, None, &headers)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert!(text.contains(&job.id));
    assert!(!text.contains("never-in-diagnostics"));
    let (status, _, summary) = srv
        .http_with_headers(Method::GET, "/api/v1/deliveries?limit=0", None, &headers)
        .await;
    assert_eq!(status, StatusCode::OK);
    let summary: serde_json::Value = serde_json::from_str(&summary).unwrap();
    assert_eq!(summary["queues"]["evaluate"]["dead"], 1);
    assert_eq!(summary["dead_letters"], json!([]));
    let metrics = srv.http_raw(Method::GET, "/metrics", None).await.2;
    assert!(metrics.contains("rustflow_dead_letters{queue=\"evaluate\"} 1"));
    let mut invalid = request.clone();
    invalid["reason"] = json!(" ");
    assert_eq!(
        srv.http_with_headers(Method::POST, api, Some(invalid), &headers)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    for expected in [StatusCode::ACCEPTED, StatusCode::CONFLICT] {
        assert_eq!(
            srv.http_with_headers(Method::POST, api, Some(request.clone()), &headers)
                .await
                .0,
            expected
        );
    }
    srv.shutdown().await;
}

#[tokio::test]
async fn replay_after_deployment_repair_runs_the_saved_action_once() {
    use rustflow_storage::Lane;
    let srv = M3TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("repair", "target"))
        .await
        .unwrap();
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("repair", "process"))
        .await
        .unwrap();
    let mut definition = UpsertDeployment {
        work_pool_id: Some(pool.id),
        parameter_schema: json!({"type":"object","required":["env"],"properties":{"env":{"type":"string"}}}),
        ..UpsertDeployment::new(flow.id, "repair")
    };
    let dep = srv
        .storage
        .deployments()
        .upsert_deployment(definition.clone())
        .await
        .unwrap();
    let mut rule = json!({
        "name":"repair","enabled":true,
        "trigger":{"kind":"reactive","event_name_prefix":"rustflow.webhook.repair","threshold":1,"within_ms":10000},
        "actions":[{"kind":"trigger_deployment","deployment_id":dep.id,"name_prefix":"original"}]
    });
    assert_eq!(
        srv.http_json(Method::POST, "/api/v1/automations", Some(rule.clone()))
            .await
            .0,
        StatusCode::OK
    );
    let (status, event) = srv
        .http_json(Method::POST, "/webhooks/repair", Some(json!({})))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let jobs = srv.storage.events();
    let failed = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if let Some(dead) = jobs.dead_letters(0, 1).await.unwrap().pop() {
                break dead;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(failed.kind, "action");
    assert!(
        failed
            .job_id
            .contains(event["event"]["id"].as_str().unwrap())
    );
    rule["actions"][0]["name_prefix"] = json!("edited");
    assert_eq!(
        srv.http_json(Method::POST, "/api/v1/automations", Some(rule))
            .await
            .0,
        StatusCode::OK
    );
    definition.parameters = json!({"env":"fixed"});
    srv.storage
        .deployments()
        .upsert_deployment(definition)
        .await
        .unwrap();
    let body = json!({"kind":failed.kind,"job_id":failed.job_id,"replays":failed.replays,"reason":"Repaired defaults"});
    for expected in [StatusCode::ACCEPTED, StatusCode::CONFLICT] {
        assert_eq!(
            srv.http_json(
                Method::POST,
                "/api/v1/deliveries/replay",
                Some(body.clone())
            )
            .await
            .0,
            expected
        );
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while jobs.queue_depth(Lane::Action).await.unwrap().pending > 0 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(jobs.dead_letters(0, 10).await.unwrap().is_empty());
    let runs = srv
        .storage
        .flow_runs()
        .list_flow_runs(&Default::default(), rustflow_core::Pagination::new(10, 0))
        .await
        .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].name, "original-repair");
    assert_eq!(
        runs[0].idempotency_key.as_deref(),
        Some(failed.job_id.as_str())
    );
    srv.shutdown().await;
}
