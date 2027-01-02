//! Real M7 P2 end-to-end tests covering:
//! 1. Artifacts CRUD + attachment to `GET /api/v1/flow-runs/{id}`.
//! 2. Task DAG `upstream_task_run_ids` round-trip via gRPC `CreateTaskRun` -> HTTP `GET /api/v1/flow-runs/{id}`.
//! 3. Live SSE log streaming (`GET /api/v1/logs/stream`) receiving real-time logs ingested via gRPC `StreamLogs` + global `GET /api/v1/logs` filtering.
//! 4. Typed Blocks schema validation (`400`), AES-256-GCM secret-field encryption at rest, masking in list/upsert, and decryption on single GET.
//! 5. RBAC (`viewer` / `operator` / `admin`), Basic Auth, dynamic DB API keys, `X-Rustflow-Workspace` scoping, and immutable Audit Logs.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{BasicUserConfig, Role, RunState, ScopedApiKeyConfig, UpsertFlow, now_utc};
use rustflow_proto::convert::datetime_to_proto;
use rustflow_proto::v1;
use rustflow_proto::v1::orchestration_service_client::OrchestrationServiceClient;
use rustflow_server::ServerState;
use rustflow_storage::{SqliteStorage, StorageBackend};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;

struct M7TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl M7TestServer {
    async fn start(state_fn: impl FnOnce(ServerState) -> ServerState) -> Self {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_m7.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&db_path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let shutdown = CancellationToken::new();
        let state = state_fn(ServerState::new(storage.clone()));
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

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn http_req(
        &self,
        method: Method,
        path: &str,
        auth_header: Option<&str>,
        workspace: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let stream = TcpStream::connect(self.addr).await.expect("connect");
        let io = TokioIo::new(stream);
        let (mut sender, conn) = http1::handshake(io).await.expect("handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let payload = body
            .map(|v| serde_json::to_vec(&v).unwrap())
            .unwrap_or_default();
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "127.0.0.1");
        if let Some(auth) = auth_header {
            builder = builder.header(header::AUTHORIZATION, auth);
        }
        if let Some(ws) = workspace {
            builder = builder.header("x-rustflow-workspace", ws);
        }
        if !payload.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        let req = builder.body(Full::new(Bytes::from(payload))).unwrap();
        let resp = sender.send_request(req).await.expect("send request");
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let val = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
        (status, val)
    }

    async fn stop(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

#[tokio::test]
async fn artifacts_dag_edges_and_live_sse_logs_end_to_end() {
    let srv = M7TestServer::start(|s| s).await;

    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m7", "obs-flow"))
        .await
        .unwrap();

    let ch = Endpoint::from_shared(srv.url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut orch = OrchestrationServiceClient::new(ch);

    let run = orch
        .create_flow_run(v1::CreateFlowRunRequest {
            flow_id: flow.id.to_string(),
            deployment_id: None,
            work_pool_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "obs-run".to_string(),
            initial_state: Some(RunState::running().into()),
            parameters_json: "{}".to_string(),
            idempotency_key: None,
        })
        .await
        .unwrap()
        .into_inner();

    let t1 = orch
        .create_task_run(v1::CreateTaskRunRequest {
            flow_run_id: run.id.clone(),
            task_key: "extract".to_string(),
            name: "extract".to_string(),
            cache_key: None,
            upstream_task_run_ids: vec![],
            initial_state: Some(RunState::running().into()),
            attempt: 1,
        })
        .await
        .unwrap()
        .into_inner();
    let t2 = orch
        .create_task_run(v1::CreateTaskRunRequest {
            flow_run_id: run.id.clone(),
            task_key: "load".to_string(),
            name: "load".to_string(),
            cache_key: None,
            upstream_task_run_ids: vec![t1.id.clone()],
            initial_state: Some(RunState::running().into()),
            attempt: 1,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(t2.upstream_task_run_ids, vec![t1.id.clone()]);

    // Create markdown artifact attached to run & t2.
    let (art_st, art_body) = srv
        .http_req(
            Method::POST,
            "/api/v1/artifacts",
            None,
            None,
            Some(json!({
                "key": "etl-report",
                "kind": "markdown",
                "flow_run_id": run.id,
                "task_run_id": t2.id,
                "description": "Summary report",
                "data": { "markdown": "# ETL Complete\nInserted 10 rows" }
            })),
        )
        .await;
    assert_eq!(art_st, StatusCode::CREATED);
    let art_id = art_body["artifact"]["id"].as_str().unwrap().to_string();

    // GET /api/v1/flow-runs/{id} returns upstream_task_run_ids AND artifacts.
    let (det_st, det_body) = srv
        .http_req(
            Method::GET,
            &format!("/api/v1/flow-runs/{}", run.id),
            None,
            None,
            None,
        )
        .await;
    assert_eq!(det_st, StatusCode::OK);
    assert_eq!(det_body["artifacts"].as_array().unwrap().len(), 1);
    let t2_json = det_body["task_runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == t2.id)
        .unwrap();
    assert_eq!(t2_json["upstream_task_run_ids"], json!([t1.id]));

    // Subscribe to live SSE log stream BEFORE sending gRPC logs.
    let stream = TcpStream::connect(srv.addr).await.unwrap();
    let io = TokioIo::new(stream);
    let (mut sender, conn) = http1::handshake(io).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let sse_req = Request::builder()
        .method(Method::GET)
        .uri(format!(
            "/api/v1/logs/stream?flow_run_id={}&level=warn",
            run.id
        ))
        .header(header::HOST, "127.0.0.1")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mut sse_resp = sender.send_request(sse_req).await.unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);

    tokio::time::sleep(Duration::from_millis(30)).await;

    let log_stream = tokio_stream::iter(vec![
        v1::LogEntryMessage {
            id: String::new(),
            flow_run_id: Some(run.id.clone()),
            task_run_id: Some(t1.id.clone()),
            level: "INFO".to_string(),
            message: "ignored info".to_string(),
            logger_name: "m7.extract".to_string(),
            timestamp: Some(datetime_to_proto(now_utc())),
        },
        v1::LogEntryMessage {
            id: String::new(),
            flow_run_id: Some(run.id.clone()),
            task_run_id: Some(t2.id.clone()),
            level: "WARNING".to_string(),
            message: "live warning payload".to_string(),
            logger_name: "m7.load".to_string(),
            timestamp: Some(datetime_to_proto(now_utc())),
        },
    ]);
    orch.stream_logs(log_stream).await.unwrap();

    let chunk = tokio::time::timeout(Duration::from_secs(2), sse_resp.body_mut().frame())
        .await
        .expect("SSE timeout")
        .expect("frame present")
        .expect("frame ok")
        .into_data()
        .unwrap();
    let chunk_str = String::from_utf8_lossy(&chunk);
    assert!(
        chunk_str.contains("live warning payload"),
        "expected warning log over SSE, got: {chunk_str}"
    );
    assert!(!chunk_str.contains("ignored info"));

    // Global log search endpoint filters by task_run_id + q.
    let (logs_st, logs_body) = srv
        .http_req(
            Method::GET,
            &format!("/api/v1/logs?task_run_id={}&q=warning&level=warn", t2.id),
            None,
            None,
            None,
        )
        .await;
    assert_eq!(logs_st, StatusCode::OK);
    assert_eq!(logs_body["logs"].as_array().unwrap().len(), 1);

    // Delete artifact works.
    let (del_st, del_body) = srv
        .http_req(
            Method::DELETE,
            &format!("/api/v1/artifacts/{art_id}"),
            None,
            None,
            None,
        )
        .await;
    assert_eq!(del_st, StatusCode::OK);
    assert_eq!(del_body["deleted"], json!(true));

    srv.stop().await;
}

#[tokio::test]
async fn typed_blocks_schema_validation_encryption_and_masking() {
    let srv =
        M7TestServer::start(|s| s.with_secret_key(Some("m7-block-secret-key".to_string()))).await;

    let (bt_st, bt_body) = srv
        .http_req(Method::GET, "/api/v1/block-types", None, None, None)
        .await;
    assert_eq!(bt_st, StatusCode::OK);
    assert!(
        bt_body["block_types"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b["slug"] == "postgres-connector")
    );

    // Invalid schema (missing required password, port out of range) -> 400.
    let (bad_st, _) = srv
        .http_req(
            Method::POST,
            "/api/v1/blocks",
            None,
            None,
            Some(json!({
                "block_type_slug": "postgres-connector",
                "name": "dw",
                "data": { "host": "db", "port": 99999, "database": "dw", "username": "u" }
            })),
        )
        .await;
    assert_eq!(bad_st, StatusCode::BAD_REQUEST);

    // Valid block masks password in upsert & list responses.
    let (ok_st, ok_body) = srv
        .http_req(
            Method::POST,
            "/api/v1/blocks",
            None,
            None,
            Some(json!({
                "block_type_slug": "postgres-connector",
                "name": "dw",
                "data": {
                    "host": "dw.internal",
                    "port": 5432,
                    "database": "analytics",
                    "username": "etl",
                    "password": "super-secret-pg-password",
                    "ssl_mode": "require"
                }
            })),
        )
        .await;
    assert_eq!(ok_st, StatusCode::OK);
    assert_eq!(ok_body["block"]["data"]["password"], json!("********"));

    // Confirm ciphertext at rest in SQLite/storage.
    let raw = srv
        .storage
        .blocks()
        .get_block_document("postgres-connector", "dw")
        .await
        .unwrap()
        .unwrap();
    let stored_pw = &raw.data["password"];
    assert_eq!(stored_pw["__rustflow_encrypted"], json!("v1"));
    assert_ne!(stored_pw, &json!("super-secret-pg-password"));

    // List response masks secret field.
    let (_, list_body) = srv
        .http_req(Method::GET, "/api/v1/blocks", None, None, None)
        .await;
    assert_eq!(
        list_body["blocks"][0]["data"]["password"],
        json!("********")
    );

    // Single GET decrypts transparently.
    let (get_st, get_body) = srv
        .http_req(
            Method::GET,
            "/api/v1/blocks/postgres-connector/dw",
            None,
            None,
            None,
        )
        .await;
    assert_eq!(get_st, StatusCode::OK);
    assert_eq!(
        get_body["block"]["data"]["password"],
        json!("super-secret-pg-password")
    );

    let (del_st, del_body) = srv
        .http_req(
            Method::DELETE,
            "/api/v1/blocks/postgres-connector/dw",
            None,
            None,
            None,
        )
        .await;
    assert_eq!(del_st, StatusCode::OK);
    assert_eq!(del_body["deleted"], json!(true));

    srv.stop().await;
}

#[tokio::test]
async fn operator_checkpoint_contract() {
    let srv = M7TestServer::start(|s| {
        s.with_scoped_keys(vec![
            ScopedApiKeyConfig {
                name: "reader".into(),
                key: "read-only".into(),
                role: Role::Viewer,
                workspace: "default".into(),
            },
            ScopedApiKeyConfig {
                name: "worker".into(),
                key: "worker-key".into(),
                role: Role::Operator,
                workspace: "default".into(),
            },
        ])
    })
    .await;
    let url = "/api/v1/checkpoints/exec-1/part.0";
    let list = "/api/v1/checkpoints/exec-1";
    assert_eq!(
        srv.http_req(Method::GET, list, Some("Bearer read-only"), None, None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let operator = Some("Bearer worker-key");
    let payload = Some(json!({"expected_revision":0,"value":null}));
    for (method, body) in [(Method::GET, None), (Method::PUT, payload.clone())] {
        assert_eq!(
            srv.http_req(method, url, Some("Bearer read-only"), None, body)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        srv.http_req(Method::GET, url, operator, None, None).await.0,
        StatusCode::NOT_FOUND
    );
    let (status, saved) = srv
        .http_req(Method::PUT, url, operator, None, payload.clone())
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(saved["revision"], 1);
    assert!(saved["value"].is_null());
    let (status, page) = srv.http_req(Method::GET, list, operator, None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["checkpoints"][0]["step"], "part.0");
    assert!(page["checkpoints"][0].get("value").is_none());
    assert_eq!(
        srv.http_req(Method::PUT, url, operator, None, payload)
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        srv.http_req(Method::GET, url, operator, None, None).await.1,
        saved
    );
}

#[tokio::test]
async fn rbac_basic_auth_dynamic_keys_workspaces_and_audit_logs() {
    let srv = M7TestServer::start(|s| {
        s.with_api_keys(vec!["admin-static".to_string()])
            .with_scoped_keys(vec![ScopedApiKeyConfig {
                name: "viewer-ci".to_string(),
                key: "viewer-tok".to_string(),
                role: Role::Viewer,
                workspace: "default".to_string(),
            }])
            .with_basic_auth(vec![BasicUserConfig {
                username: "ops".to_string(),
                password: "secret".to_string(),
                role: Role::Operator,
                workspace: "team-a".to_string(),
            }])
    })
    .await;

    // 1. Viewer can GET non-secret routes, gets 403 on write and secret reveal.
    let (st, who) = srv
        .http_req(
            Method::GET,
            "/api/v1/auth/whoami",
            Some("Bearer viewer-tok"),
            None,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(who["principal"]["role"], json!("viewer"));

    let (st, _) = srv
        .http_req(
            Method::POST,
            "/api/v1/workspaces",
            Some("Bearer viewer-tok"),
            None,
            Some(json!({ "name": "forbidden" })),
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = srv
        .http_req(
            Method::GET,
            "/api/v1/variables/any_secret",
            Some("Bearer viewer-tok"),
            None,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Operator via Basic Auth ("ops:secret" -> "b3BzOnNlY3JldA==") scoped to team-a.
    // Wrong workspace -> 403; matching workspace -> 200; admin route -> 403.
    let (st, _) = srv
        .http_req(
            Method::GET,
            "/api/v1/flows",
            Some("Basic b3BzOnNlY3JldA=="),
            Some("default"),
            None,
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = srv
        .http_req(
            Method::GET,
            "/api/v1/flows",
            Some("Basic b3BzOnNlY3JldA=="),
            Some("team-a"),
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = srv
        .http_req(
            Method::GET,
            "/api/v1/audit-logs",
            Some("Basic b3BzOnNlY3JldA=="),
            Some("team-a"),
            None,
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 3. Admin creates dynamic scoped API key -> key works -> revoke -> 401.
    let (st, key_body) = srv
        .http_req(
            Method::POST,
            "/api/v1/auth/keys",
            Some("Bearer admin-static"),
            None,
            Some(json!({ "name": "dyn-op", "role": "operator", "workspace": "team-a" })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED);
    let dyn_key = key_body["api_key"].as_str().unwrap().to_string();
    let dyn_id = key_body["record"]["id"].as_str().unwrap().to_string();
    let auth_dyn = format!("Bearer {dyn_key}");

    let (st, _) = srv
        .http_req(
            Method::GET,
            "/api/v1/auth/whoami",
            Some(&auth_dyn),
            Some("team-a"),
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);

    let (st, rev_body) = srv
        .http_req(
            Method::DELETE,
            &format!("/api/v1/auth/keys/{dyn_id}"),
            Some("Bearer admin-static"),
            None,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rev_body["revoked"], json!(true));

    let (st, _) = srv
        .http_req(
            Method::GET,
            "/api/v1/auth/whoami",
            Some(&auth_dyn),
            Some("team-a"),
            None,
        )
        .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // 4. Audit logs recorded mutations and 401/403 denials.
    let (st, audit_body) = srv
        .http_req(
            Method::GET,
            "/api/v1/audit-logs?limit=50",
            Some("Bearer admin-static"),
            None,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let logs = audit_body["audit_logs"].as_array().unwrap();
    assert!(logs.iter().any(|e| e["status_code"] == 403));
    assert!(logs.iter().any(|e| e["status_code"] == 401));
    assert!(logs.iter().any(|e| e["path"] == "/api/v1/auth/keys"));

    srv.stop().await;
}

#[tokio::test]
async fn grpc_enforces_db_only_api_keys_roles_and_workspace_scope() {
    use rustflow_core::CreateApiKeyRecord;
    use rustflow_server::auth::hash_api_key;
    use tonic::{Code, Request};

    let srv = M7TestServer::start(|s| s).await;

    let op_raw = "rf_db_operator_team_a";
    let viewer_raw = "rf_db_viewer_global";
    srv.storage
        .governance()
        .create_api_key(CreateApiKeyRecord {
            name: "db-op".to_string(),
            key_prefix: "rf_db_op".to_string(),
            key_hash: hash_api_key(op_raw),
            role: Role::Operator,
            workspace: "team-a".to_string(),
            expires_at: None,
        })
        .await
        .unwrap();
    srv.storage
        .governance()
        .create_api_key(CreateApiKeyRecord {
            name: "db-viewer".to_string(),
            key_prefix: "rf_db_vi".to_string(),
            key_hash: hash_api_key(viewer_raw),
            role: Role::Viewer,
            workspace: "*".to_string(),
            expires_at: None,
        })
        .await
        .unwrap();

    let ch = Endpoint::from_shared(srv.url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut orch = OrchestrationServiceClient::new(ch);

    // 1. Missing credentials must NOT bypass auth even with zero static keys.
    let err = orch
        .list_flow_runs(v1::ListFlowRunsRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");

    // 2. Viewer DB key rejected on gRPC plane.
    let mut req = Request::new(v1::ListFlowRunsRequest::default());
    req.metadata_mut().insert(
        "authorization",
        format!("Bearer {viewer_raw}").parse().unwrap(),
    );
    let err = orch.list_flow_runs(req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err:?}");

    // 3. Operator DB key scoped to team-a rejected on default workspace.
    let mut req = Request::new(v1::ListFlowRunsRequest::default());
    req.metadata_mut()
        .insert("authorization", format!("Bearer {op_raw}").parse().unwrap());
    req.metadata_mut()
        .insert("x-rustflow-workspace", "default".parse().unwrap());
    let err = orch.list_flow_runs(req).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err:?}");

    // 4. Operator DB key scoped to team-a succeeds on team-a workspace.
    let mut req = Request::new(v1::ListFlowRunsRequest::default());
    req.metadata_mut()
        .insert("authorization", format!("Bearer {op_raw}").parse().unwrap());
    req.metadata_mut()
        .insert("x-rustflow-workspace", "team-a".parse().unwrap());
    orch.list_flow_runs(req)
        .await
        .expect("scoped DB operator key succeeds on matching workspace");

    srv.stop().await;
}

#[tokio::test]
async fn stream_work_picks_up_updated_template_and_builtin_block_type_protected() {
    use rustflow_core::{CreateFlowRun, UpsertWorkPool};
    use rustflow_proto::v1::worker_service_client::WorkerServiceClient;

    let srv = M7TestServer::start(|s| s).await;

    // 1. Overwriting a built-in block type slug must fail with 400.
    let (st, _) = srv
        .http_req(
            Method::POST,
            "/api/v1/block-types",
            None,
            None,
            Some(json!({
                "slug": "secret-credential",
                "display_name": "Hijacked",
                "schema": { "type": "object", "properties": {} },
                "secret_fields": []
            })),
        )
        .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 2. stream_work must emit updated base_job_template without reconnect.
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m7", "template-refresh"))
        .await
        .unwrap();
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool {
            name: "refresh-pool".to_string(),
            pool_type: "process".to_string(),
            base_job_template: json!({ "command": ["echo", "old"] }),
            paused: false,
        })
        .await
        .unwrap();

    let ch = Endpoint::from_shared(srv.url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut worker = WorkerServiceClient::new(ch);
    let mut stream = worker
        .stream_work(v1::StreamWorkRequest {
            native_gpu_driver: String::new(),
            worker_id: String::new(),
            work_pool_id: pool.id.to_string(),
            max_concurrent: 2,
            session_id: String::new(),
        })
        .await
        .unwrap()
        .into_inner();

    tokio::time::sleep(Duration::from_millis(50)).await;
    srv.storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool {
            name: "refresh-pool".to_string(),
            pool_type: "process".to_string(),
            base_job_template: json!({ "command": ["echo", "updated"] }),
            paused: false,
        })
        .await
        .unwrap();
    srv.storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: None,
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "refresh-run".to_string(),
            initial_state: RunState::scheduled(Some(now_utc())),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .unwrap();

    let assignment = tokio::time::timeout(Duration::from_secs(3), stream.message())
        .await
        .expect("timed out waiting for assignment")
        .expect("stream ok")
        .expect("assignment present");
    assert!(
        assignment.job_template_json.contains("updated"),
        "expected updated template, got {}",
        assignment.job_template_json
    );

    srv.stop().await;
}

#[tokio::test]
async fn log_stream_replay_preserves_new_entries_and_publishes_each_id_once() {
    use rustflow_core::{LogFilter, Pagination};
    let mut observer = None;
    let server = M7TestServer::start(|state| {
        observer = Some(state.log_hub.subscribe());
        state
    })
    .await;
    let mut observer = observer.unwrap();
    let mut client = OrchestrationServiceClient::connect(server.url())
        .await
        .unwrap();
    let entry = |message: &str| v1::LogEntryMessage {
        id: uuid::Uuid::now_v7().to_string(),
        message: message.into(),
        level: "INFO".into(),
        logger_name: "replay".into(),
        timestamp: Some(datetime_to_proto(now_utc())),
        ..Default::default()
    };
    let first = entry("already committed");
    let second = entry("new after reconnect");
    let send = |mut client: OrchestrationServiceClient<_>, batch: Vec<_>| async move {
        client
            .stream_logs(tokio_stream::iter(batch))
            .await
            .unwrap()
            .into_inner()
            .accepted
    };
    assert_eq!(send(client.clone(), vec![first.clone()]).await, 1);
    let mut replay = vec![first.clone(); 127];
    replay.push(second.clone());
    replay.push(second.clone());
    replay.push(entry("after batch boundary"));
    assert_eq!(send(client.clone(), replay).await, 2);
    assert_eq!(send(client.clone(), vec![first, second]).await, 0);
    for expected in [
        "already committed",
        "new after reconnect",
        "after batch boundary",
    ] {
        assert_eq!(observer.try_recv().unwrap().message, expected);
    }
    assert!(observer.try_recv().is_err());
    let logs = server
        .storage
        .logs()
        .query_logs(&LogFilter::default(), Pagination::new(10, 0))
        .await
        .unwrap();
    assert_eq!(logs.len(), 3);

    // Clients that omit IDs still create distinct entries.
    let anonymous = v1::LogEntryMessage {
        id: String::new(),
        ..entry("same text")
    };
    let response = client
        .stream_logs(tokio_stream::iter([anonymous.clone(), anonymous]))
        .await
        .unwrap();
    assert_eq!(response.into_inner().accepted, 2);
    let a = observer.try_recv().unwrap();
    let b = observer.try_recv().unwrap();
    assert_ne!(a.id, b.id);
    drop(observer);
    server.stop().await;
}

#[tokio::test]
async fn live_and_historical_filters_share_inclusive_microsecond_time_bounds() {
    let srv = M7TestServer::start(|s| s).await;
    let query =
        "since=2030-04-01T01:02:03.001Z&until=2030-04-01T01:02:03.001Z&level=warning&q=ETL%25";
    let stream = TcpStream::connect(srv.addr).await.unwrap();
    let (mut sender, conn) = http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .uri(format!("/api/v1/logs/stream?{query}"))
        .header(header::HOST, "127.0.0.1")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let mut response = sender.send_request(req).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let logs = [
        ("too early", "2030-04-01T01:02:03.000999999Z", "etl%"),
        ("too late", "2030-04-01T01:02:03.001001Z", "etl%"),
        ("wrong logger", "2030-04-01T01:02:03.001Z", "etlX"),
        ("in range", "2030-04-01T01:02:03.001000999Z", "etl%"),
    ].map(|(message, timestamp, logger_name)| json!({
        "level": "Warning", "logger_name": logger_name, "timestamp": timestamp, "message": message
    }));
    let (status, _) = srv
        .http_req(
            Method::POST,
            "/api/v1/logs",
            None,
            None,
            Some(json!({"logs": logs})),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, history) = srv
        .http_req(
            Method::GET,
            &format!("/api/v1/logs?{query}"),
            None,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(history["logs"].as_array().unwrap().len(), 1);
    assert_eq!(history["logs"][0]["message"], "in range");
    let frame = tokio::time::timeout(Duration::from_secs(2), response.body_mut().frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    let first = std::str::from_utf8(&frame).unwrap().lines().next().unwrap();
    let live: Value = serde_json::from_str(first.strip_prefix("data:").unwrap()).unwrap();
    assert_eq!(live, history["logs"][0]);
    drop(response);
    drop(sender);
    srv.stop().await;
}
