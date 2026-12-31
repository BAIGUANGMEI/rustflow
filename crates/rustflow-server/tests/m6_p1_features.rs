//! Real M6 P1 end-to-end tests covering:
//! 1. Work Queues CRUD + priority ordering + paused queue skip + queue concurrency limit via gRPC `PollWork`.
//! 2. Server-side JSON `parameter_schema` validation (and object parameter merging) on trigger & backfill.
//! 3. Deployment `concurrency_limit` + `collision_strategy` (`cancel_new`, `cancel_old` signaling `SignalHub`, `enqueue`).
//! 4. Multi-schedule deployment (`schedules: [cron, interval]`) in both `SchedulerService::tick` and HTTP backfill.
//! 5. Global concurrency rate-limit decay (`slot_decay_per_second`) via HTTP + `LeaseRepo`.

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
    AcquireLeaseOutcome, AcquireLeaseRequest, ApplyFlowRunState, CollisionStrategy, CreateFlowRun,
    FlowRunId, RunState, Schedule, StateType, UpsertDeployment, UpsertFlow, UpsertWorkPool,
    now_utc,
};
use rustflow_proto::v1;
use rustflow_proto::v1::orchestration_service_client::OrchestrationServiceClient;
use rustflow_proto::v1::worker_service_client::WorkerServiceClient;
use rustflow_server::ServerState;
use rustflow_services::{SchedulerConfig, SchedulerService};
use rustflow_storage::{SqliteStorage, StorageBackend};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;

struct M6TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl M6TestServer {
    async fn start() -> Self {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_m6.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&db_path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let shutdown = CancellationToken::new();
        // These tests issue their own scheduler ticks. An automatic lookahead
        // during fixture setup can enqueue an unrelated run before assertions.
        let state = ServerState::new(storage.clone()).with_background_services(false);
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

    async fn http_json(
        &self,
        method: Method,
        path: &str,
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
        if !payload.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        let req = builder.body(Full::new(Bytes::from(payload))).unwrap();
        let resp = sender.send_request(req).await.expect("send request");
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json_val: Value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
        (status, json_val)
    }

    async fn stop(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

#[tokio::test]
async fn conditional_registration_preserves_operator_settings_and_exact_names() {
    let srv = M6TestServer::start().await;
    let pools = "/api/v1/work-pools";
    let name = "ops + batch/1";
    let filter = "name=ops+%2B+batch%2F1";

    let (status, pool) = srv
        .http_json(
            Method::POST,
            pools,
            Some(json!({
                "name": name, "pool_type": "docker", "base_job_template": {"image": "owner:1"},
                "paused": true, "if_not_exists": true,
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let queues = format!(
        "{pools}/{}/queues",
        pool["work_pool"]["id"].as_str().unwrap()
    );

    for (path, key, defaults, settings) in [
        (pools, "work_pool", json!({"pool_type":"process"}), pool),
        (queues.as_str(), "work_queue", json!({"priority":1}), {
            let (st, queue) = srv
                .http_json(
                    Method::POST,
                    &queues,
                    Some(json!({
                        "name": name, "priority": 9, "concurrency_limit": 2, "paused": true,
                        "description": "operator", "if_not_exists": true,
                    })),
                )
                .await;
            assert_eq!(st, StatusCode::OK);
            queue
        }),
    ] {
        let mut draft = defaults;
        draft["name"] = json!(name);
        draft["if_not_exists"] = json!(true);
        let (st, stored) = srv.http_json(Method::POST, path, Some(draft.clone())).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(stored, settings);

        draft["name"] = json!("another");
        assert_eq!(
            srv.http_json(Method::POST, path, Some(draft.clone()))
                .await
                .0,
            StatusCode::OK
        );
        let list = format!("{key}s");
        let (st, matches) = srv
            .http_json(Method::GET, &format!("{path}?{filter}"), None)
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(matches[&list], json!([settings[key]]));
        let (_, none) = srv
            .http_json(Method::GET, &format!("{path}?name=ops"), None)
            .await;
        assert_eq!(none[&list], json!([]));

        // Normal explicit upserts still replace the operator's settings.
        draft["name"] = json!(name);
        draft.as_object_mut().unwrap().remove("if_not_exists");
        let (st, replaced) = srv.http_json(Method::POST, path, Some(draft)).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(replaced[key]["id"], settings[key]["id"]);
        assert_eq!(replaced[key]["paused"], false);
    }
    let (_, skipped) = srv
        .http_json(Method::GET, &format!("{pools}?{filter}&offset=1"), None)
        .await;
    assert_eq!(skipped["work_pools"], json!([]));
    srv.stop().await;
}

#[tokio::test]
async fn work_queues_priority_pause_and_cap_enforced_over_http_and_grpc() {
    let srv = M6TestServer::start().await;

    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m6", "queue-e2e"))
        .await
        .unwrap();
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("m6-pool", "process"))
        .await
        .unwrap();

    let (st, q_high_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/work-pools/{}/queues", pool.id),
            Some(json!({ "name": "critical", "priority": 1, "concurrency_limit": 1 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let q_high_id = q_high_body["work_queue"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (st, q_low_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/work-pools/{}/queues", pool.id),
            Some(json!({ "name": "batch", "priority": 5 })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let q_low_id = q_low_body["work_queue"]["id"].as_str().unwrap().to_string();

    let (st, q_paused_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/work-pools/{}/queues", pool.id),
            Some(json!({ "name": "frozen", "priority": 1, "paused": true })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let q_paused_id = q_paused_body["work_queue"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (list_st, list_body) = srv
        .http_json(
            Method::GET,
            &format!("/api/v1/work-pools/{}/queues", pool.id),
            None,
        )
        .await;
    assert_eq!(list_st, StatusCode::OK);
    assert_eq!(list_body["work_queues"].as_array().unwrap().len(), 3);

    // Create 4 scheduled runs directly via storage.
    let t0 = now_utc() - ChronoDuration::seconds(5);
    let mk = |name: &str, qid: &str| CreateFlowRun {
        flow_id: flow.id,
        deployment_id: None,
        work_pool_id: Some(pool.id),
        work_queue_id: Some(qid.parse().unwrap()),
        parent_task_run_id: None,
        root_flow_run_id: None,
        name: name.to_string(),
        initial_state: RunState::scheduled(Some(t0)),
        parameters: json!({}),
        idempotency_key: None,
        skip_late_expiration: false,
    };
    let r_paused = srv
        .storage
        .flow_runs()
        .create_flow_run(mk("paused", &q_paused_id))
        .await
        .unwrap();
    let r_low = srv
        .storage
        .flow_runs()
        .create_flow_run(mk("low", &q_low_id))
        .await
        .unwrap();
    let r_high1 = srv
        .storage
        .flow_runs()
        .create_flow_run(mk("high-1", &q_high_id))
        .await
        .unwrap();
    let r_high2 = srv
        .storage
        .flow_runs()
        .create_flow_run(mk("high-2", &q_high_id))
        .await
        .unwrap();

    let channel = Endpoint::from_shared(srv.url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut worker_client = WorkerServiceClient::new(channel);
    let polled = worker_client
        .poll_work(v1::PollWorkRequest {
            work_pool_id: pool.id.to_string(),
            worker_id: String::new(),
            limit: 4,
            session_id: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    let names: Vec<String> = polled
        .assignments
        .into_iter()
        .map(|a| a.flow_run.unwrap().name)
        .collect();
    assert_eq!(names, vec!["high-1", "low"]);

    // Confirm paused and capped runs remain scheduled.
    assert_eq!(
        srv.storage
            .flow_runs()
            .get_flow_run(r_high2.id)
            .await
            .unwrap()
            .state_type,
        StateType::Scheduled
    );
    assert_eq!(
        srv.storage
            .flow_runs()
            .get_flow_run(r_paused.id)
            .await
            .unwrap()
            .state_type,
        StateType::Scheduled
    );
    assert_eq!(
        srv.storage
            .flow_runs()
            .get_flow_run(r_high1.id)
            .await
            .unwrap()
            .state_type,
        StateType::Pending
    );
    assert_eq!(
        srv.storage
            .flow_runs()
            .get_flow_run(r_low.id)
            .await
            .unwrap()
            .state_type,
        StateType::Pending
    );

    // Filter HTTP /api/v1/flow-runs?work_queue_id=...
    let (flt_st, flt_body) = srv
        .http_json(
            Method::GET,
            &format!("/api/v1/flow-runs?work_queue_id={q_high_id}"),
            None,
        )
        .await;
    assert_eq!(flt_st, StatusCode::OK);
    assert_eq!(flt_body["flow_runs"].as_array().unwrap().len(), 2);

    // Delete queue returns true.
    let (del_st, del_body) = srv
        .http_json(
            Method::DELETE,
            &format!("/api/v1/work-queues/{q_paused_id}"),
            None,
        )
        .await;
    assert_eq!(del_st, StatusCode::OK);
    assert_eq!(del_body["deleted"], json!(true));

    srv.stop().await;
}

#[tokio::test]
async fn deployment_poll_requires_scope_and_a_live_session() {
    let srv = M6TestServer::start().await;
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("scope", "process"))
        .await
        .unwrap();
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("scope", "test"))
        .await
        .unwrap();
    let dep = srv
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            work_pool_id: Some(pool.id),
            entrypoint: Some("main.py:sample".into()),
            ..UpsertDeployment::new(flow.id, "target")
        })
        .await
        .unwrap();
    for (name, deployment_id) in [
        ("unbound", None),
        ("one", Some(dep.id)),
        ("two", Some(dep.id)),
    ] {
        let mut run = CreateFlowRun::new(flow.id, name, RunState::scheduled(Some(now_utc())));
        run.deployment_id = deployment_id;
        run.work_pool_id = Some(pool.id);
        srv.storage.flow_runs().create_flow_run(run).await.unwrap();
    }

    let mut client = WorkerServiceClient::connect(srv.url()).await.unwrap();
    let register = v1::RegisterWorkerRequest {
        work_pool_name: pool.name,
        worker_name: "serve".into(),
        metadata_json: "{}".into(),
    };
    let worker = client
        .register_worker(register.clone())
        .await
        .unwrap()
        .into_inner();
    let req = v1::PollDeploymentWorkRequest {
        worker_id: worker.worker_id,
        session_id: worker.session_id,
        work_pool_id: worker.work_pool_id,
        deployment_id: dep.id.to_string(),
        limit: 4,
        max_concurrent: 1,
    };
    for invalid in [
        v1::PollDeploymentWorkRequest {
            deployment_id: String::new(),
            ..req.clone()
        },
        v1::PollDeploymentWorkRequest {
            session_id: String::new(),
            ..req.clone()
        },
        v1::PollDeploymentWorkRequest {
            worker_id: String::new(),
            ..req.clone()
        },
        v1::PollDeploymentWorkRequest {
            limit: 0,
            ..req.clone()
        },
        v1::PollDeploymentWorkRequest {
            max_concurrent: 0,
            ..req.clone()
        },
    ] {
        let err = client.poll_deployment_work(invalid).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
    let first = client
        .poll_deployment_work(req.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.assignments.len(), 1);
    let assignment = &first.assignments[0];
    assert_eq!(assignment.entrypoint.as_deref(), Some("main.py:sample"));
    assert_eq!(assignment.flow_run.as_ref().unwrap().name, "one");
    let blocked = client
        .poll_deployment_work(req.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(blocked.assignments.is_empty());
    client.register_worker(register).await.unwrap();
    let err = client.poll_deployment_work(req).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Aborted);
    drop(client);
    srv.stop().await;
}

#[tokio::test]
async fn schedules_are_validated_on_activation_before_any_deployment_write() {
    let srv = M6TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .get_or_create_flow("m6", "activation")
        .await
        .unwrap();
    let path = "/api/v1/deployments";
    let save = |body| srv.http_json(Method::POST, path, Some(body));
    let valid = json!({"kind": "interval", "seconds": 120});
    let mut req = json!({"flow_id": flow.id, "name": "activate", "schedule": valid});
    let (status, created) = save(req.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let original = &created["deployment"];
    for invalid in [
        json!({"kind":"interval","seconds":0}),
        json!({"kind":"interval","seconds":u64::MAX}),
        json!({"kind":"cron","timezone":"UTC","expression":"bad"}),
        json!({"kind":"cron","timezone":"No/Such","expression":"0 1 * * *"}),
        json!({"kind":"rrule","timezone":"UTC","rrule":"FREQ=UNKNOWN"}),
        json!({"kind":"rrule","timezone":"No/Such","rrule":"FREQ=DAILY"}),
    ] {
        req["schedule"] = invalid.clone();
        let (status, body) = save(req.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        let (status, body) = save(json!({
            "flow_id":flow.id,"name":"activate","schedules":[valid, invalid]
        }))
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body["error"].as_str().unwrap().contains("schedules[1]"));
    }
    let (status, body) = srv.http_json(Method::GET, path, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["deployments"], json!([original]));

    req["paused"] = json!(true);
    let (status, draft) = save(req.clone()).await;
    assert_eq!(status, StatusCode::OK, "{draft}");
    req["paused"] = json!(false);
    assert_eq!(save(req.clone()).await.0, StatusCode::BAD_REQUEST);
    let (_, body) = srv.http_json(Method::GET, path, None).await;
    assert_eq!(body["deployments"][0], draft["deployment"]);

    // A nonempty list takes precedence over the legacy schedule field.
    req["schedules"] = json!([valid]);
    let (status, activated) = save(req).await;
    assert_eq!(status, StatusCode::OK, "{activated}");
    assert_eq!(activated["deployment"]["schedule"]["seconds"], 120);
    assert_eq!(activated["deployment"]["paused"], false);
    srv.stop().await;
}

#[tokio::test]
async fn only_active_schedules_need_complete_default_parameters() {
    let srv = M6TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m6", "defaults"))
        .await
        .unwrap();
    let mut body = json!({
        "flow_id": flow.id,
        "name": "with-required-input",
        "parameter_schema": {"type": "object", "required": ["region"]},
        "parameters": {}
    });
    let path = "/api/v1/deployments";
    let (st, _) = srv.http_json(Method::POST, path, Some(body.clone())).await;
    assert_eq!(st, StatusCode::OK);
    body["schedule"] = json!({"kind": "interval", "seconds": 3600});
    body["paused"] = json!(true);
    let (st, _) = srv.http_json(Method::POST, path, Some(body.clone())).await;
    assert_eq!(st, StatusCode::OK);
    body["paused"] = json!(false);
    let (st, invalid) = srv.http_json(Method::POST, path, Some(body.clone())).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert!(invalid["error"].as_str().unwrap().contains("region"));
    body["parameters"] = json!({"region": "eu"});
    let (st, _) = srv.http_json(Method::POST, path, Some(body)).await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn server_side_parameter_schema_validation_and_merging_on_trigger_and_backfill() {
    let srv = M6TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m6", "schema-flow"))
        .await
        .unwrap();

    let (st, dep_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow.id,
                "name": "validated-dep",
                "schedule": {
                    "kind": "interval",
                    "seconds": 3600,
                    "anchor_time": "2026-12-29T00:00:00Z"
                },
                "parameters": { "env": "prod", "batch_size": 100 },
                "parameter_schema": {
                    "type": "object",
                    "properties": {
                        "env": { "type": "string", "enum": ["dev", "prod"] },
                        "batch_size": { "type": "integer", "minimum": 1, "maximum": 500 },
                        "dry_run": { "type": "boolean" }
                    },
                    "required": ["env", "batch_size"],
                    "additionalProperties": false
                }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let dep_id = dep_body["deployment"]["id"].as_str().unwrap().to_string();

    // Invalid enum and float-for-integer on trigger -> 400.
    let (bad_st, bad_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{dep_id}/run"),
            Some(json!({ "parameters": { "env": "staging", "batch_size": 12.5 } })),
        )
        .await;
    assert_eq!(bad_st, StatusCode::BAD_REQUEST);
    let err_msg = bad_body["error"].as_str().unwrap();
    assert!(err_msg.contains("enum"), "{err_msg}");
    assert!(err_msg.contains("integer"), "{err_msg}");

    // Partial override merges defaults cleanly and passes -> 201.
    let (ok_st, ok_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{dep_id}/run"),
            Some(json!({ "parameters": { "dry_run": true } })),
        )
        .await;
    assert_eq!(ok_st, StatusCode::CREATED);
    assert_eq!(
        ok_body["flow_run"]["parameters"],
        json!({ "env": "prod", "batch_size": 100, "dry_run": true })
    );

    // Invalid backfill override -> 400.
    let (bf_bad_st, _) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{dep_id}/backfill"),
            Some(json!({
                "start_time": "2026-12-29T00:00:00Z",
                "end_time": "2026-12-29T02:00:00Z",
                "parameters": { "batch_size": 9999 }
            })),
        )
        .await;
    assert_eq!(bf_bad_st, StatusCode::BAD_REQUEST);

    // Delete deployment endpoint works.
    let (del_st, del_body) = srv
        .http_json(
            Method::DELETE,
            &format!("/api/v1/deployments/{dep_id}"),
            None,
        )
        .await;
    assert_eq!(del_st, StatusCode::OK);
    assert_eq!(del_body["deleted"], json!(true));

    srv.stop().await;
}

async fn cancel_old_fixture() -> (
    M6TestServer,
    rustflow_core::Deployment,
    rustflow_core::FlowRun,
    sqlx::SqlitePool,
) {
    use rustflow_core::MisfirePolicy;

    let srv = M6TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("failure", "collision"))
        .await
        .unwrap();
    let dep = srv
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            concurrency_limit: Some(1),
            collision_strategy: CollisionStrategy::CancelOld,
            schedule: Some(Schedule::Interval {
                seconds: 60,
                anchor_time: None,
            }),
            misfire_policy: MisfirePolicy::Skip,
            ..UpsertDeployment::new(flow.id, "durable-first")
        })
        .await
        .unwrap();
    let old = srv
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            deployment_id: Some(dep.id),
            ..CreateFlowRun::new(flow.id, "already-running", RunState::running())
        })
        .await
        .unwrap();
    let db = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(srv._temp_dir.path().join("rustflow_m6.db")),
    )
    .await
    .unwrap();
    (srv, dep, old, db)
}

#[tokio::test]
async fn non_object_parameters_cannot_replace_a_running_deployment() {
    let (srv, dep, old, db) = cancel_old_fixture().await;
    let ts = now_utc();
    for bad in [json!([]), json!("x"), json!(1), json!(false)] {
        for (suffix, body) in [
            ("run", json!({"parameters": bad})),
            (
                "backfill",
                json!({"parameters": bad, "start_time": ts, "end_time": ts}),
            ),
        ] {
            let (status, response) = srv
                .http_json(
                    Method::POST,
                    &format!("/api/v1/deployments/{}/{suffix}", dep.id),
                    Some(body),
                )
                .await;
            let state = srv
                .storage
                .flow_runs()
                .get_flow_run(old.id)
                .await
                .unwrap()
                .state_type;
            assert_eq!(state, StateType::Running, "{suffix} returned {status}");
            assert_eq!(status, StatusCode::BAD_REQUEST, "{suffix}: {response}");
            assert!(response["error"].as_str().unwrap().contains("parameters"));
        }
        let (status, _) = srv
            .http_json(
                Method::POST,
                "/api/v1/deployments",
                Some(json!({
                    "flow_id":dep.flow_id, "name":dep.name, "parameters":bad, "paused":true
                })),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    assert_eq!(
        srv.storage
            .deployments()
            .get_deployment(dep.id)
            .await
            .unwrap(),
        dep
    );
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM flow_runs WHERE deployment_id = ?1")
        .bind(dep.id.to_string())
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(total, 1);
    db.close().await;
    srv.stop().await;
}

#[tokio::test]
async fn manual_cancel_old_never_targets_a_newer_attempt() {
    let (srv, dep, old, db) = cancel_old_fixture().await;
    // Emulate a retry being queued between collision planning and cancellation.
    sqlx::query(
        "CREATE TRIGGER retry_old AFTER INSERT ON flow_runs BEGIN
         UPDATE flow_runs SET state_type = 'scheduled', state_name = 'AwaitingRetry',
                              version = version + 1 WHERE name = 'already-running';
         END",
    )
    .execute(&db)
    .await
    .unwrap();
    let (status, _) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{}/run", dep.id),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    let retried = srv.storage.flow_runs().get_flow_run(old.id).await.unwrap();
    assert_eq!(retried.state_type, StateType::Scheduled);
    assert_eq!(retried.version, old.version + 1);
    db.close().await;
    srv.stop().await;
}

#[tokio::test]
async fn cancel_old_keeps_active_work_when_replacement_insert_fails() {
    use rustflow_core::{ActionSpec, AutomationId};
    use rustflow_events::{ActionContext, ActionExecutor, DefaultActionExecutor};

    let (srv, dep, old, db) = cancel_old_fixture().await;
    sqlx::query("CREATE TRIGGER fail_replacement BEFORE INSERT ON flow_runs BEGIN SELECT RAISE(ABORT, 'cannot insert replacement'); END")
        .execute(&db).await.unwrap();

    let (status, _) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{}/run", dep.id),
            None,
        )
        .await;
    assert!(status.is_server_error());
    let after_manual = srv.storage.flow_runs().get_flow_run(old.id).await.unwrap();

    let executor = DefaultActionExecutor::new(srv.storage.clone());
    let result = executor
        .execute(
            &ActionSpec::TriggerDeployment {
                deployment_id: dep.id,
                parameters: json!({}),
                name_prefix: None,
            },
            &ActionContext {
                automation_id: AutomationId::new(),
                automation_name: "test".into(),
                trigger_kind: "reactive".into(),
                reason: "sample".into(),
                resource_id: old.id.to_string(),
                resource_kind: "flow_run".into(),
                event: None,
                triggered_at: now_utc(),
            },
        )
        .await;
    assert!(result.is_err());
    let after_action = srv.storage.flow_runs().get_flow_run(old.id).await.unwrap();

    let scheduler = SchedulerService::new(
        srv.storage.clone(),
        SchedulerConfig {
            lookahead: ChronoDuration::zero(),
            ..SchedulerConfig::default()
        },
    );
    let due = dep.created_at + ChronoDuration::seconds(60);
    assert_eq!(scheduler.tick(due).await.unwrap().runs_created, 0);
    let after_schedule = srv.storage.flow_runs().get_flow_run(old.id).await.unwrap();
    for (source, run) in [
        ("manual", after_manual),
        ("automation", after_action),
        ("scheduler", after_schedule),
    ] {
        assert_eq!(run.state_type, StateType::Running, "{source}");
        assert_eq!(run.version, old.version, "{source}");
    }

    sqlx::query("DROP TRIGGER fail_replacement")
        .execute(&db)
        .await
        .unwrap();
    db.close().await;
    assert_eq!(scheduler.tick(due).await.unwrap().runs_created, 1);
    assert_eq!(
        srv.storage
            .flow_runs()
            .get_flow_run(old.id)
            .await
            .unwrap()
            .state_type,
        StateType::Cancelling
    );
    srv.stop().await;
}

#[tokio::test]
async fn deployment_collision_strategies_and_multi_schedule_dedup() {
    let srv = M6TestServer::start().await;
    let flow = srv
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("m6", "collision-flow"))
        .await
        .unwrap();
    let pool = srv
        .storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("coll-pool", "process"))
        .await
        .unwrap();

    // 1. cancel_new strategy.
    let (_, dep_new_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow.id,
                "work_pool_id": pool.id,
                "name": "cap-cancel-new",
                "concurrency_limit": 1,
                "collision_strategy": "cancel_new"
            })),
        )
        .await;
    let dep_new_id = dep_new_body["deployment"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (_, r1_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{dep_new_id}/run"),
            None,
        )
        .await;
    let r1_id: FlowRunId = r1_body["flow_run"]["id"].as_str().unwrap().parse().unwrap();
    let r1 = srv.storage.flow_runs().get_flow_run(r1_id).await.unwrap();
    srv.storage
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: r1.id,
            expected_version: r1.version,
            state: RunState::running(),
            reason: None,
        })
        .await
        .unwrap();

    let (r2_st, r2_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{dep_new_id}/run"),
            None,
        )
        .await;
    assert_eq!(r2_st, StatusCode::CREATED);
    assert_eq!(r2_body["flow_run"]["state_type"], json!("cancelled"));

    // 2. cancel_old strategy must emit a live gRPC cancel control signal on the running run.
    let (_, dep_old_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/deployments",
            Some(json!({
                "flow_id": flow.id,
                "work_pool_id": pool.id,
                "name": "cap-cancel-old",
                "concurrency_limit": 1,
                "collision_strategy": "cancel_old"
            })),
        )
        .await;
    let dep_old_id = dep_old_body["deployment"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (_, old1_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{dep_old_id}/run"),
            None,
        )
        .await;
    let old1_id: FlowRunId = old1_body["flow_run"]["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let old1 = srv.storage.flow_runs().get_flow_run(old1_id).await.unwrap();
    srv.storage
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: old1.id,
            expected_version: old1.version,
            state: RunState::running(),
            reason: None,
        })
        .await
        .unwrap();

    let channel = Endpoint::from_shared(srv.url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut orch_client = OrchestrationServiceClient::new(channel);
    let mut sig_stream = orch_client
        .subscribe_signals(v1::SubscribeSignalsRequest {
            flow_run_id: old1_id.to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    let (old2_st, old2_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{dep_old_id}/run"),
            None,
        )
        .await;
    assert_eq!(old2_st, StatusCode::CREATED);
    assert_eq!(old2_body["flow_run"]["state_type"], json!("scheduled"));

    let sig = tokio::time::timeout(Duration::from_secs(2), sig_stream.message())
        .await
        .expect("timed out waiting for cancel signal")
        .expect("stream ok")
        .expect("signal present");
    assert_eq!(sig.signal_type, "cancel");
    assert_eq!(
        srv.storage
            .flow_runs()
            .get_flow_run(old1_id)
            .await
            .unwrap()
            .state_type,
        StateType::Cancelling
    );

    // 3. Multi-schedule deployment deduplicates overlapping timestamps in SchedulerService & Backfill.
    let anchor = Utc.with_ymd_and_hms(2026, 12, 29, 0, 0, 0).unwrap();
    let multi_dep = srv
        .storage
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: None,
            work_queue_id: None,
            name: "multi-sched".to_string(),
            schedule: None,
            schedules: vec![
                Schedule::Interval {
                    seconds: 1800,
                    anchor_time: Some(anchor),
                },
                Schedule::Cron {
                    expression: "0 * * * *".to_string(),
                    timezone: "UTC".to_string(),
                },
            ],
            parameters: json!({}),
            parameter_schema: json!({}),
            concurrency_limit: None,
            collision_strategy: CollisionStrategy::Enqueue,
            entrypoint: None,
            working_dir: None,
            pull_steps: Vec::new(),
            paused: false,
            ..UpsertDeployment::new(flow.id, "multi-sched")
        })
        .await
        .unwrap();

    // Window [00:00, 01:00]: interval yields {00:00, 00:30, 01:00}, cron yields {00:00, 01:00} -> deduped = 3!
    let (bf_st, bf_body) = srv
        .http_json(
            Method::POST,
            &format!("/api/v1/deployments/{}/backfill", multi_dep.id),
            Some(json!({
                "start_time": "2026-12-29T00:00:00Z",
                "end_time": "2026-12-29T01:00:00Z",
                "max_runs": 10
            })),
        )
        .await;
    assert_eq!(bf_st, StatusCode::CREATED);
    assert_eq!(bf_body["count"], json!(3));

    // Scheduler tick over same window is idempotent (creates 0 new runs).
    let scheduler = SchedulerService::new(
        srv.storage.clone(),
        SchedulerConfig {
            poll_interval: Duration::from_secs(60),
            lookahead: ChronoDuration::hours(1),
            max_runs_per_deployment: 10,
            ..SchedulerConfig::default()
        },
    );
    let tick = scheduler.tick(anchor).await.unwrap();
    assert_eq!(tick.runs_created, 0);

    // 4. Rate-limit decay exposed over HTTP concurrency-limits endpoint.
    let (lim_st, lim_body) = srv
        .http_json(
            Method::POST,
            "/api/v1/concurrency-limits",
            Some(json!({ "tag": "api-decay", "max_slots": 1, "slot_decay_per_second": 2.0 })),
        )
        .await;
    assert_eq!(lim_st, StatusCode::OK);
    assert_eq!(lim_body["limit"]["slot_decay_per_second"], json!(2.0));

    let t = now_utc();
    assert!(matches!(
        srv.storage
            .leases()
            .acquire_lease(
                AcquireLeaseRequest {
                    tag: "api-decay".to_string(),
                    holder_id: "h1".to_string(),
                    slots: 1,
                    ttl_ms: 5_000,
                },
                t,
            )
            .await
            .unwrap(),
        AcquireLeaseOutcome::Acquired(_)
    ));
    assert!(matches!(
        srv.storage
            .leases()
            .acquire_lease(
                AcquireLeaseRequest {
                    tag: "api-decay".to_string(),
                    holder_id: "h2".to_string(),
                    slots: 1,
                    ttl_ms: 5_000,
                },
                t + ChronoDuration::milliseconds(200),
            )
            .await
            .unwrap(),
        AcquireLeaseOutcome::Exhausted { .. }
    ));
    assert!(matches!(
        srv.storage
            .leases()
            .acquire_lease(
                AcquireLeaseRequest {
                    tag: "api-decay".to_string(),
                    holder_id: "h2".to_string(),
                    slots: 1,
                    ttl_ms: 5_000,
                },
                t + ChronoDuration::milliseconds(600),
            )
            .await
            .unwrap(),
        AcquireLeaseOutcome::Acquired(_)
    ));

    srv.stop().await;
}
