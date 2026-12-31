//! Integration tests for M10 Web UI backend helpers:
//! upcoming scheduled runs, schedule preview validation, Basic Auth SSE streaming,
//! and embedded UI asset routes.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{BasicUserConfig, Role, Schedule, UpsertDeployment, UpsertFlow};
use rustflow_server::ServerState;
use rustflow_storage::{SqliteStorage, StorageBackend};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct M10TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl M10TestServer {
    async fn start(basic_auth: Vec<BasicUserConfig>) -> Self {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_m10.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&db_path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let shutdown = CancellationToken::new();
        let mut state = ServerState::new(storage.clone());
        state.start_background_services = false;
        state.basic_auth = basic_auth;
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
            shutdown,
            task,
        }
    }

    async fn http_raw(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        auth_header: Option<&str>,
    ) -> (StatusCode, String, String) {
        let mut headers = HeaderMap::new();
        if let Some(auth) = auth_header {
            headers.insert(header::AUTHORIZATION, auth.parse().unwrap());
        }
        let (status, headers, raw) = self.request(method, path, body, headers).await;
        let ct = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        (status, ct, String::from_utf8_lossy(&raw).into_owned())
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        headers: HeaderMap,
    ) -> (StatusCode, HeaderMap, Bytes) {
        let stream = TcpStream::connect(self.addr).await.expect("connect");
        let io = TokioIo::new(stream);
        let (mut sender, conn) = http1::handshake(io).await.expect("handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let bytes = body
            .map(|v| serde_json::to_vec(&v).expect("json"))
            .unwrap_or_default();
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, self.addr.to_string());
        if !bytes.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        builder.headers_mut().unwrap().extend(headers);
        let req = builder.body(Full::new(Bytes::from(bytes))).expect("req");
        let resp = sender.send_request(req).await.expect("send");
        let (parts, body) = resp.into_parts();
        let raw = body.collect().await.expect("body").to_bytes();
        (parts.status, parts.headers, raw)
    }

    async fn stop(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

fn encode_basic(user: &str, pass: &str) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let input = format!("{user}:{pass}");
    let bytes = input.as_bytes();
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    format!("Basic {out}")
}

#[tokio::test]
async fn schedule_preview_honors_existing_anchors_and_expired_rrules() {
    let srv = M10TestServer::start(Vec::new()).await;
    let preview = |body| srv.http_raw(Method::POST, "/api/v1/schedules/preview", Some(body), None);
    let start = rustflow_core::now_utc() + chrono::Duration::hours(2);
    let explicit = start + chrono::Duration::minutes(1);
    let (status, _, raw) = preview(json!({
        "default_anchor": start, "count": 3,
        "schedules": [
            {"kind":"interval","seconds":3600},
            {"kind":"interval","seconds":3600,"anchor_time": explicit}
        ]
    }))
    .await;
    assert_eq!(status, StatusCode::OK, "{raw}");
    let body: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(
        body["occurrences"],
        json!([start, explicit, start + chrono::Duration::hours(1)])
    );
    let (status, _, raw) = preview(json!({
        "default_anchor": "2020-01-01T00:00:00Z",
        "schedules": [{"kind":"rrule","rrule":"FREQ=MINUTELY;COUNT=2","timezone":"UTC"}]
    }))
    .await;
    assert_eq!(status, StatusCode::OK, "{raw}");
    assert_eq!(
        serde_json::from_str::<Value>(&raw).unwrap()["occurrences"],
        json!([])
    );
    srv.stop().await;
}

#[tokio::test]
async fn upcoming_includes_older_deployments_and_only_deduplicates_within_each() {
    let srv = M10TestServer::start(Vec::new()).await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("ops", "daily"))
        .await
        .unwrap();
    let deployments = srv.storage.deployments();
    let anchor = rustflow_core::now_utc() + chrono::Duration::minutes(1);
    for name in ["first", "second"] {
        let mut dep = UpsertDeployment::new(flow.id, name);
        dep.schedules = vec![
            Schedule::Interval {
                seconds: 60,
                anchor_time: Some(anchor),
            },
            Schedule::Interval {
                seconds: 120,
                anchor_time: Some(anchor),
            },
        ];
        deployments.upsert_deployment(dep).await.unwrap();
    }
    // The two active schedules are older than the first page of manual deployments.
    for i in 0..501 {
        deployments
            .upsert_deployment(UpsertDeployment::new(flow.id, format!("manual-{i}")))
            .await
            .unwrap();
    }

    let (status, _, raw) = srv
        .http_raw(
            Method::GET,
            "/api/v1/deployments/upcoming?limit=3",
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{raw}");
    let body: Value = serde_json::from_str(&raw).unwrap();
    let runs = body["upcoming"].as_array().unwrap();
    assert_eq!(runs.len(), 3);
    assert_eq!(runs[0]["scheduled_time"], json!(anchor));
    assert_eq!(runs[1]["scheduled_time"], json!(anchor));
    assert_ne!(runs[0]["deployment_id"], runs[1]["deployment_id"]);
    assert_eq!(
        runs[2]["scheduled_time"],
        json!(anchor + chrono::Duration::minutes(1))
    );
    assert!(runs.iter().all(|r| r["schedule"]["seconds"] == 60));
    srv.stop().await;
}

#[tokio::test]
async fn m10_upcoming_deployments_and_schedule_preview() {
    let srv = M10TestServer::start(Vec::new()).await;

    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("analytics", "hourly_metrics"))
        .await
        .expect("flow");

    let mut active_dep = UpsertDeployment::new(flow.id, "active-multi");
    active_dep.schedules = vec![
        Schedule::Interval {
            seconds: 120,
            anchor_time: None,
        },
        Schedule::Cron {
            expression: "*/5 * * * *".to_string(),
            timezone: "UTC".to_string(),
        },
    ];
    active_dep.schedule = active_dep.schedules.first().cloned();
    let active_saved = srv
        .storage
        .deployments()
        .upsert_deployment(active_dep)
        .await
        .expect("active dep");

    let mut paused_dep = UpsertDeployment::new(flow.id, "paused-hourly");
    paused_dep.schedules = vec![Schedule::Interval {
        seconds: 60,
        anchor_time: None,
    }];
    paused_dep.schedule = paused_dep.schedules.first().cloned();
    paused_dep.paused = true;
    srv.storage
        .deployments()
        .upsert_deployment(paused_dep)
        .await
        .expect("paused dep");

    // 1. Upcoming merges multi-schedules, excludes paused deployments, and sorts ascending.
    let (status, _, raw) = srv
        .http_raw(
            Method::GET,
            "/api/v1/deployments/upcoming?limit=6&horizon_hours=2",
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "raw={raw}");
    let body: Value = serde_json::from_str(&raw).expect("json");
    let upcoming = body["upcoming"].as_array().expect("upcoming array");
    assert_eq!(upcoming.len(), 6);
    let mut prev: Option<chrono::DateTime<chrono::Utc>> = None;
    for item in upcoming {
        assert_eq!(item["deployment_id"], active_saved.id.to_string());
        assert_eq!(item["deployment_name"], "active-multi");
        let ts_raw = item["scheduled_time"].as_str().expect("scheduled_time");
        let ts = chrono::DateTime::parse_from_rfc3339(ts_raw)
            .expect("valid rfc3339")
            .with_timezone(&chrono::Utc);
        if let Some(p) = prev {
            assert!(p <= ts, "expected ascending order: {p} <= {ts}");
        }
        prev = Some(ts);
    }

    // 2. Valid schedule preview returns merged deduplicated timestamps.
    let (p_status, _, p_raw) = srv
        .http_raw(
            Method::POST,
            "/api/v1/schedules/preview",
            Some(json!({
                "schedules": [
                    { "kind": "cron", "expression": "*/10 * * * *", "timezone": "UTC" },
                    { "kind": "interval", "seconds": 300, "anchor_time": null }
                ],
                "count": 5
            })),
            None,
        )
        .await;
    assert_eq!(p_status, StatusCode::OK, "preview={p_raw}");
    let p_body: Value = serde_json::from_str(&p_raw).expect("preview json");
    let occ = p_body["occurrences"].as_array().expect("occurrences");
    assert_eq!(occ.len(), 5);

    // 3. Invalid cron returns 400 Bad Request.
    let (bad_status, _, _) = srv
        .http_raw(
            Method::POST,
            "/api/v1/schedules/preview",
            Some(json!({
                "schedules": [
                    { "kind": "cron", "expression": "not-a-cron", "timezone": "UTC" }
                ]
            })),
            None,
        )
        .await;
    assert_eq!(bad_status, StatusCode::BAD_REQUEST);

    // 4. Embedded UI assets & docs serve cleanly.
    let (idx_st, idx_ct, idx_body) = srv.http_raw(Method::GET, "/", None, None).await;
    assert_eq!(idx_st, StatusCode::OK);
    assert!(idx_ct.contains("text/html"));
    assert!(idx_body.contains("rustflow"));
    assert!(idx_body.contains("/assets/app.css"));
    assert!(idx_body.contains("/assets/app.js"));
    assert!(idx_body.contains("/api/v1/events/stream"));

    let (css_st, css_ct, css_body) = srv
        .http_raw(Method::GET, "/assets/app.css", None, None)
        .await;
    assert_eq!(css_st, StatusCode::OK);
    assert!(css_ct.contains("text/css"));
    assert!(!css_body.is_empty());

    let (js_st, js_ct, js_body) = srv
        .http_raw(Method::GET, "/assets/app.js", None, None)
        .await;
    assert_eq!(js_st, StatusCode::OK);
    assert!(js_ct.contains("javascript"));
    assert!(!js_body.is_empty());

    let (docs_st, docs_ct, docs_body) = srv.http_raw(Method::GET, "/docs", None, None).await;
    assert_eq!(docs_st, StatusCode::OK);
    assert!(docs_ct.contains("text/html"));
    assert!(docs_body.contains("/openapi.json"));
    assert!(docs_body.contains(".panel {"));
    assert!(docs_body.contains(".btn-primary {"));
    assert!(docs_body.contains(".code-box {"));
    assert!(docs_body.contains("extractBodyExample(entry.op)"));
    assert!(docs_body.contains("rf_auth_config"));
    assert!(docs_body.contains("X-Rustflow-Workspace"));
    assert!(docs_body.contains("state.abortController.abort()"));

    srv.stop().await;
}

#[tokio::test]
async fn pool_summaries_keep_pagination_and_exact_name_semantics() {
    let srv = M10TestServer::start(Vec::new()).await;
    for name in ["beta", "alpha"] {
        let mut cmd = rustflow_core::UpsertWorkPool::new(name, "process");
        cmd.base_job_template = json!({"args": [name]});
        cmd.paused = name == "beta";
        srv.storage
            .work_pools()
            .upsert_work_pool(cmd)
            .await
            .unwrap();
    }
    let get = |query: &'static str| {
        let srv = &srv;
        async move {
            let (status, _, body) = srv
                .http_raw(
                    Method::GET,
                    &format!("/api/v1/work-pools?{query}"),
                    None,
                    None,
                )
                .await;
            assert_eq!(status, StatusCode::OK);
            serde_json::from_str::<Value>(&body).unwrap()["work_pools"].clone()
        }
    };
    let full = get("name=beta").await;
    assert_eq!(full[0]["base_job_template"], json!({"args": ["beta"]}));
    let expected = json!([{
        "id": full[0]["id"], "name": "beta", "pool_type": "process", "paused": true
    }]);
    assert_eq!(get("summary=true&limit=1&offset=1").await, expected);
    assert_eq!(get("summary=true&name=beta").await, expected);
    assert_eq!(get("summary=true&name=beta&offset=1").await, json!([]));
    assert_eq!(get("summary=true&name=be").await, json!([]));
    assert_eq!(get("summary=false&limit=1&offset=1").await, full);
    srv.stop().await;
}

#[tokio::test]
async fn overview_requires_a_viewer_and_omits_job_and_worker_payloads() {
    use rustflow_core::{RegisterWorker, UpsertWorkPool, now_utc};
    let srv = M10TestServer::start(vec![BasicUserConfig {
        username: "reader".into(),
        password: "test-password".into(),
        role: Role::Viewer,
        workspace: "*".into(),
    }])
    .await;
    let path = "/api/v1/overview";
    assert_eq!(
        srv.http_raw(Method::GET, path, None, None).await.0,
        StatusCode::UNAUTHORIZED
    );
    let auth = encode_basic("reader", "test-password");
    let (status, _, body) = srv.http_raw(Method::GET, path, None, Some(&auth)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({
            "work_pool_count": 0, "online_worker_count": 0, "enabled_automation_count": 0,
            "work_pools": []
        })
    );

    let mut cmd = UpsertWorkPool::new("alpha", "process");
    cmd.base_job_template = json!({"env": {"example": "not-in-overview"}});
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(cmd)
        .await
        .unwrap();
    let mut worker = RegisterWorker::new(pool.id, "sample");
    worker.metadata = json!({"data": "not-in-overview"});
    srv.storage
        .workers()
        .register_worker(worker, now_utc())
        .await
        .unwrap();
    let (status, _, body) = srv.http_raw(Method::GET, path, None, Some(&auth)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap(),
        json!({
            "work_pool_count": 1, "online_worker_count": 1, "enabled_automation_count": 0,
            "work_pools": [{
                "id": pool.id, "name": "alpha", "pool_type": "process", "paused": false,
                "workers": 1, "online": 1, "draining": 0
            }]
        })
    );
    srv.stop().await;
}

#[tokio::test]
async fn m10_events_stream_accepts_basic_auth_and_rejects_unauthenticated() {
    let basic_users = vec![BasicUserConfig {
        username: "ops".to_string(),
        password: "secret-password".to_string(),
        role: Role::Viewer,
        workspace: "*".to_string(),
    }];
    let srv = M10TestServer::start(basic_users).await;

    // Without auth -> 401.
    let (unauth_status, _, _) = srv
        .http_raw(Method::GET, "/api/v1/events/stream", None, None)
        .await;
    assert_eq!(unauth_status, StatusCode::UNAUTHORIZED);

    // With Basic Auth header -> 200 text/event-stream.
    let auth_header = encode_basic("ops", "secret-password");
    let mut stream = TcpStream::connect(srv.addr).await.expect("connect");
    let req = format!(
        "GET /api/v1/events/stream HTTP/1.1\r\nHost: {}\r\nAuthorization: {}\r\nAccept: text/event-stream\r\n\r\n",
        srv.addr, auth_header
    );
    stream.write_all(req.as_bytes()).await.expect("write");

    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut status_line))
        .await
        .expect("timeout status")
        .expect("read status");
    assert!(
        status_line.contains("200 OK"),
        "expected 200 OK, got: {status_line}"
    );

    let mut saw_sse_ct = false;
    loop {
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
            .await
            .expect("timeout header")
            .expect("read header");
        if line == "\r\n" || line.is_empty() {
            break;
        }
        if line.to_ascii_lowercase().starts_with("content-type:")
            && line.to_ascii_lowercase().contains("text/event-stream")
        {
            saw_sse_ct = true;
        }
    }
    assert!(saw_sse_ct, "expected text/event-stream content-type");

    srv.stop().await;
}

#[tokio::test]
async fn m10_flow_runs_phase_and_state_types_filters() {
    use rustflow_core::{CreateFlowRun, RunState};

    let srv = M10TestServer::start(Vec::new()).await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m10", "phase-filter"))
        .await
        .expect("flow");

    for (name, state) in [
        ("run-running", RunState::running()),
        ("run-cancelling", RunState::cancelling()),
        ("run-scheduled", RunState::scheduled(None)),
        ("run-pending", RunState::pending()),
        (
            "run-paused",
            RunState::new(rustflow_core::StateType::Paused),
        ),
        ("run-completed", RunState::completed()),
        ("run-failed", RunState::failed("boom")),
    ] {
        srv.storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: None,
                work_pool_id: None,
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: name.to_string(),
                initial_state: state,
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .expect("create flow run");
    }

    let get_names = |path: String| {
        let srv = &srv;
        async move {
            let (st, _, raw) = srv.http_raw(Method::GET, &path, None, None).await;
            assert_eq!(st, StatusCode::OK, "path={path} raw={raw}");
            let v: Value = serde_json::from_str(&raw).expect("json");
            let mut names: Vec<String> = v["flow_runs"]
                .as_array()
                .expect("flow_runs array")
                .iter()
                .map(|r| r["name"].as_str().unwrap().to_string())
                .collect();
            names.sort();
            names
        }
    };

    assert_eq!(
        get_names("/api/v1/flow-runs?phase=active".to_string()).await,
        vec!["run-cancelling", "run-running"]
    );
    assert_eq!(
        get_names("/api/v1/flow-runs?phase=upcoming".to_string()).await,
        vec!["run-paused", "run-pending", "run-scheduled"]
    );
    assert_eq!(
        get_names("/api/v1/flow-runs?phase=past".to_string()).await,
        vec!["run-completed", "run-failed"]
    );
    assert_eq!(
        get_names("/api/v1/flow-runs?state_types=running,failed".to_string()).await,
        vec!["run-failed", "run-running"]
    );
    // Intersection of phase=upcoming and state_type=scheduled yields only scheduled.
    assert_eq!(
        get_names("/api/v1/flow-runs?phase=upcoming&state_type=scheduled".to_string()).await,
        vec!["run-scheduled"]
    );
    // Disjoint intersection yields empty list.
    assert!(
        get_names("/api/v1/flow-runs?phase=past&state_type=running".to_string())
            .await
            .is_empty()
    );
    let (bad_st, _, _) = srv
        .http_raw(Method::GET, "/api/v1/flow-runs?phase=invalid", None, None)
        .await;
    assert_eq!(bad_st, StatusCode::BAD_REQUEST);

    srv.stop().await;
}

#[tokio::test]
async fn embedded_assets_negotiate_and_revalidate_without_changing_api_responses() {
    let srv = M10TestServer::start(Vec::new()).await;
    let path = "/assets/app.js?version=test";
    let (status, plain, body) = srv.request(Method::GET, path, None, HeaderMap::new()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!plain.contains_key(header::CONTENT_ENCODING));
    assert_eq!(plain[header::CACHE_CONTROL], "no-cache");

    let mut request = HeaderMap::new();
    request.insert(header::ACCEPT_ENCODING, "gzip".parse().unwrap());
    request.insert(header::IF_NONE_MATCH, plain[header::ETAG].clone());
    let (status, gzip, encoded) = srv.request(Method::GET, path, None, request.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(encoded.len() < body.len());
    assert_eq!(gzip[header::CONTENT_ENCODING], "gzip");
    assert_ne!(gzip[header::ETAG], plain[header::ETAG]);
    let (status, head, bytes) = srv.request(Method::HEAD, path, None, request.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(bytes.is_empty());
    assert_eq!(head[header::CONTENT_LENGTH], encoded.len().to_string());

    let tag = gzip[header::ETAG].to_str().unwrap();
    for value in ["*", tag, &format!("\"other\", W/{tag}")] {
        request.insert(header::IF_NONE_MATCH, value.parse().unwrap());
        let (status, cached, bytes) = srv.request(Method::GET, path, None, request.clone()).await;
        assert_eq!(status, StatusCode::NOT_MODIFIED);
        assert!(bytes.is_empty());
        assert_eq!(cached[header::ETAG], tag);
        assert_eq!(cached[header::VARY], "Accept-Encoding");
        assert_eq!(cached[header::CACHE_CONTROL], "no-cache");
    }
    request.insert(header::IF_MATCH, format!("W/{tag}").parse().unwrap());
    assert_eq!(
        srv.request(Method::GET, path, None, request.clone())
            .await
            .0,
        StatusCode::PRECONDITION_FAILED
    );

    request.clear();
    request.insert(header::ACCEPT_ENCODING, "*;q=0".parse().unwrap());
    assert_eq!(
        srv.request(Method::GET, path, None, request.clone())
            .await
            .0,
        StatusCode::NOT_ACCEPTABLE
    );
    request.insert(header::ACCEPT_ENCODING, "gzip".parse().unwrap());
    let (status, api, _) = srv
        .request(Method::GET, "/api/v1/stats", None, request)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!api.contains_key(header::CONTENT_ENCODING));
    assert!(!api.contains_key(header::ETAG));
    for missing in [
        "/assets/missing.js",
        "/assets/docs.html",
        "/assets/../index.html",
    ] {
        let status = srv.http_raw(Method::GET, missing, None, None).await.0;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    srv.stop().await;
}

#[tokio::test]
async fn embedded_chunks_are_available_offline_under_their_immutable_urls() {
    let srv = M10TestServer::start(Vec::new()).await;
    let chunks = include_str!("../src/ui/chunks.txt");
    assert!(!chunks.is_empty());
    for name in chunks.lines() {
        let url = format!("/assets/{name}");
        let (status, headers, body) = srv.request(Method::GET, &url, None, HeaderMap::new()).await;
        assert_eq!(status, StatusCode::OK, "{url}");
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "application/javascript; charset=utf-8"
        );
        assert_eq!(
            headers[header::CACHE_CONTROL],
            "public, max-age=31536000, immutable"
        );
        assert!(!body.is_empty());
        let mut request = HeaderMap::new();
        request.insert(header::IF_NONE_MATCH, headers[header::ETAG].clone());
        assert_eq!(
            srv.request(Method::GET, &url, None, request).await.0,
            StatusCode::NOT_MODIFIED
        );
    }
    srv.stop().await;
}
