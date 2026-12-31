//! Real end-to-end integration tests exercising the single-port Axum (HTTP/1.1) + Tonic (gRPC h2c)
//! server backed by a real SQLite WAL database and driven by `rustflow-sdk-rust`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{RunState, TransitionDecision};
use rustflow_proto::v1;
use rustflow_sdk_rust::{
    ClientConfig, FlowOptions, FlowRunner, RustflowClient, SdkError, TaskOptions, TaskOutcome,
};
use rustflow_server::ServerState;
use rustflow_storage::{SqliteStorage, StorageBackend};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

struct TestServer {
    _temp_dir: TempDir,
    addr: SocketAddr,
    storage: Arc<dyn StorageBackend>,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl TestServer {
    async fn start() -> Self {
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path().join("rustflow_e2e.db");
        let storage: Arc<dyn StorageBackend> = Arc::new(
            SqliteStorage::connect(&db_path, 4, 5_000, true)
                .await
                .expect("sqlite wal"),
        );

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");
        let shutdown = CancellationToken::new();

        let state = ServerState::new(storage.clone());
        let task_shutdown = shutdown.clone();
        let task = tokio::spawn(async move {
            rustflow_server::serve(listener, state, task_shutdown)
                .await
                .expect("server exited cleanly");
        });

        Self {
            _temp_dir: temp_dir,
            addr,
            storage,
            shutdown,
            task,
        }
    }

    fn grpc_endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn client(&self) -> RustflowClient {
        let mut cfg = ClientConfig::new(self.grpc_endpoint());
        cfg.log_flush_interval = Duration::from_millis(25);
        RustflowClient::connect(cfg)
            .await
            .expect("connect grpc client")
    }

    async fn http_json(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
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
            .header("host", self.addr.to_string());
        if !payload.is_empty() {
            builder = builder.header("content-type", "application/json");
        }

        let req = builder.body(Full::new(payload)).expect("build request");
        let resp = sender.send_request(req).await.expect("send http request");
        let status = resp.status();
        let raw = resp
            .into_body()
            .collect()
            .await
            .expect("collect body")
            .to_bytes();
        let json: Value = serde_json::from_slice(&raw).expect("parse json response");
        (status, json)
    }

    async fn stop(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

#[tokio::test]
async fn e2e_registration_distinguishes_omitted_labels_from_explicit_replacement() {
    use v1::orchestration_service_client::OrchestrationServiceClient;

    let server = TestServer::start().await;
    let mut grpc = OrchestrationServiceClient::connect(server.grpc_endpoint())
        .await
        .unwrap();
    let path = "/api/v1/flows";
    let labels = json!({"team": "qa", "nested": {"daily": true}});
    let http_register = |body| server.http_json(Method::POST, path, Some(body));
    let request = |labels_json: &str| v1::UpsertFlowRequest {
        namespace: "default".into(),
        name: "etl".into(),
        labels_json: labels_json.into(),
    };
    let (status, original) = http_register(json!({"name":"etl", "labels":labels})).await;
    assert_eq!(status, StatusCode::OK);
    for body in [json!({"name":"etl"}), json!({"name":"etl", "labels":null})] {
        let (status, found) = http_register(body).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(found, original);
    }
    for raw in ["", "  "] {
        let found = grpc.upsert_flow(request(raw)).await.unwrap().into_inner();
        assert_eq!(found.id, original["flow"]["id"]);
        assert_eq!(
            serde_json::from_str::<Value>(&found.labels_json).unwrap(),
            labels
        );
    }

    let cleared = grpc.upsert_flow(request("{}")).await.unwrap().into_inner();
    assert_eq!(cleared.labels_json, "{}");
    let (_, found) = http_register(json!({"name":"etl"})).await;
    assert_eq!(found["flow"]["labels"], json!({}));
    grpc.upsert_flow(request(&labels.to_string()))
        .await
        .unwrap();
    let (status, cleared) = http_register(json!({"name":"etl", "labels":{}})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cleared["flow"]["labels"], json!({}));
    assert_eq!(cleared["flow"]["id"], original["flow"]["id"]);

    server.stop().await;
}

#[tokio::test]
async fn e2e_registration_from_rust_runner_preserves_and_can_clear_metadata() {
    let server = TestServer::start().await;
    let client = server.client().await;
    let labels = json!({"team": "ops"});
    let original = client
        .upsert_flow("reports", "daily", labels)
        .await
        .unwrap();
    let options = FlowOptions::new("reports", "daily");
    FlowRunner::run(&client, options.clone(), |_| async { Ok(()) })
        .await
        .unwrap();
    assert_eq!(
        client.get_or_create_flow("reports", "daily").await.unwrap(),
        original
    );
    FlowRunner::run(&client, options.with_labels(json!({})), |_| async {
        Ok(())
    })
    .await
    .unwrap();
    let cleared = client.get_or_create_flow("reports", "daily").await.unwrap();
    assert_eq!(cleared.id, original.id);
    assert_eq!(cleared.labels_json, "{}");
    server.stop().await;
}

#[tokio::test]
async fn e2e_registration_and_run_inputs_reject_invalid_grpc_shapes() {
    use v1::orchestration_service_client::OrchestrationServiceClient;
    let server = TestServer::start().await;
    let mut grpc = OrchestrationServiceClient::connect(server.grpc_endpoint())
        .await
        .unwrap();
    let register = |ns: &str, name: &str, raw: &str| v1::UpsertFlowRequest {
        namespace: ns.into(),
        name: name.into(),
        labels_json: raw.into(),
    };
    for (ns, name) in [(" ", "daily"), ("etl", "\t")] {
        let err = grpc.upsert_flow(register(ns, name, "")).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
    let flow = grpc
        .upsert_flow(register(" etl ", " daily ", r#"{"ok":true}"#))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(flow.namespace, "etl");
    assert_eq!(flow.name, "daily");
    let run = |raw: &str| v1::CreateFlowRunRequest {
        flow_id: flow.id.clone(),
        name: "test".into(),
        parameters_json: raw.into(),
        ..Default::default()
    };
    for raw in ["[]", "false", "42", "null", r#""value""#, "{"] {
        let err = grpc
            .upsert_flow(register("etl", "daily", raw))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("labels_json"));
        let err = grpc.create_flow_run(run(raw)).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("parameters_json"));
    }
    assert_eq!(
        grpc.upsert_flow(register("etl", "daily", ""))
            .await
            .unwrap()
            .into_inner(),
        flow
    );
    let created = grpc.create_flow_run(run("")).await.unwrap().into_inner();
    assert_eq!(created.parameters_json, "{}");
    server.stop().await;
}

#[tokio::test]
async fn e2e_idempotent_replay_does_not_enter_an_active_or_finished_rust_flow() {
    let server = TestServer::start().await;
    let client = server.client().await;
    let opts = FlowOptions::new("billing", "charge").with_idempotency_key("invoice-7");
    let executions = AtomicUsize::new(0);
    let retry = || {
        FlowRunner::run(&client, opts.clone(), |_| async {
            executions.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    };
    let first = FlowRunner::run(&client, opts.clone(), |_| async {
        executions.fetch_add(1, Ordering::SeqCst);
        // The first call is already running when the second one resolves the key.
        let replay = retry().await;
        assert_eq!(executions.load(Ordering::SeqCst), 1);
        assert!(matches!(replay, Err(SdkError::Aborted(_))));
        Ok(())
    })
    .await
    .unwrap();
    assert!(matches!(retry().await, Err(SdkError::Aborted(_))));
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    let stored = server
        .storage
        .flow_runs()
        .get_flow_run(first.flow_run_id)
        .await
        .unwrap();
    assert_eq!(stored.state_type, rustflow_core::StateType::Completed);
    assert_eq!(stored.version, 3);
    server.stop().await;
}

#[tokio::test]
async fn e2e_idempotent_replay_recovers_a_matching_unstarted_run() {
    let server = TestServer::start().await;
    let client = server.client().await;
    let flow = client
        .get_or_create_flow("billing", "charge")
        .await
        .unwrap();
    let pending = client
        .create_flow_run(v1::CreateFlowRunRequest {
            flow_id: flow.id,
            name: "charge-run".into(),
            parameters_json: r#"{"amount": 3}"#.into(),
            idempotency_key: Some("invoice-8".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    let opts = FlowOptions::new("billing", "charge")
        .with_idempotency_key("invoice-8")
        .with_parameters(json!({"amount": 3}));
    let exec = FlowRunner::run(&client, opts, |_| async { Ok(42) })
        .await
        .unwrap();
    assert_eq!(exec.output, 42);
    assert_eq!(exec.flow_run_id.to_string(), pending.id);
    server.stop().await;
}

#[tokio::test]
async fn e2e_idempotent_keys_do_not_return_other_flows_or_incompatible_inputs() {
    use v1::orchestration_service_client::OrchestrationServiceClient;
    let server = TestServer::start().await;
    let client = server.client().await;
    let mut grpc = OrchestrationServiceClient::connect(server.grpc_endpoint())
        .await
        .unwrap();
    let first = client.get_or_create_flow("etl", "first").await.unwrap();
    let second = client.get_or_create_flow("etl", "second").await.unwrap();
    let original = v1::CreateFlowRunRequest {
        flow_id: first.id,
        name: "daily".into(),
        parameters_json: r#"{"amount":2,"active":true}"#.into(),
        idempotency_key: Some("replay-1".into()),
        ..Default::default()
    };
    let stored = grpc
        .create_flow_run(original.clone())
        .await
        .unwrap()
        .into_inner();
    for other in [
        v1::CreateFlowRunRequest {
            flow_id: second.id,
            ..original.clone()
        },
        v1::CreateFlowRunRequest {
            parameters_json: r#"{"amount":3,"active":true}"#.into(),
            ..original.clone()
        },
        v1::CreateFlowRunRequest {
            root_flow_run_id: Some(stored.id.clone()),
            ..original.clone()
        },
    ] {
        let err = grpc.create_flow_run(other).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        assert!(!err.message().contains(&stored.id));
    }
    for empty in ["", "  "] {
        let err = grpc
            .create_flow_run(v1::CreateFlowRunRequest {
                idempotency_key: Some(empty.into()),
                ..original.clone()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }
    let replay = grpc
        .create_flow_run(v1::CreateFlowRunRequest {
            parameters_json: r#"{ "active": true, "amount": 2 }"#.into(),
            ..original
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stored, replay);
    server.stop().await;
}

#[tokio::test]
async fn e2e_retry_budget_survives_transitions_without_an_attempt_override() {
    use rustflow_core::{CreateFlowRun, CreateTaskRun, StateType, UpsertFlow};

    let server = TestServer::start().await;
    let client = server.client().await;
    let flow = server
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("e2e", "retry"))
        .await
        .unwrap();
    let run = server
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(flow.id, "retry", RunState::running()))
        .await
        .unwrap();
    let task = server
        .storage
        .task_runs()
        .create_task_run(CreateTaskRun::new(
            run.id,
            "child",
            "child",
            RunState::running(),
        ))
        .await
        .unwrap();
    let failure = || {
        RunState::failed("transient").with_details(json!({
            "max_retries": 2, "retry_delay_ms": 10,
        }))
    };
    let mut task_version = task.version;
    let mut flow_version = run.version;
    // The server returns next_attempt. A client may resume with a plain Running state.
    for attempt in 1..=3 {
        let (task_decision, tv) = client
            .propose_task_run_state(task.id, task_version, failure(), None)
            .await
            .unwrap();
        let (flow_decision, fv) = client
            .propose_flow_run_state(run.id, flow_version, failure(), None)
            .await
            .unwrap();
        for decision in [task_decision, flow_decision] {
            if attempt == 3 {
                assert!(
                    matches!(decision, TransitionDecision::Accept { state } if state.state_type == StateType::Failed)
                );
            } else {
                let TransitionDecision::Reject { replacement, .. } = decision else {
                    panic!("expected a retry on attempt {attempt}");
                };
                assert_eq!(replacement.state_type, StateType::AwaitingRetry);
                assert_eq!(replacement.details["next_attempt"], attempt + 1);
                assert_eq!(replacement.details["retry_delay_ms"], 10 << (attempt - 1));
            }
        }
        if attempt < 3 {
            let running = if attempt == 1 {
                RunState::running()
            } else {
                RunState::running().with_details(Value::Null)
            };
            (_, flow_version) = client
                .propose_flow_run_state(run.id, fv, running, None)
                .await
                .unwrap();
            (_, task_version) = client
                .propose_task_run_state(task.id, tv, RunState::running(), None)
                .await
                .unwrap();
        }
    }
    assert_eq!(
        server
            .storage
            .task_runs()
            .get_task_run(task.id)
            .await
            .unwrap()
            .attempt,
        3
    );
    server.stop().await;
}

#[tokio::test]
async fn e2e_flow_retries_honor_explicit_attempts_and_reject_overflow() {
    use rustflow_core::{CreateFlowRun, StateType, UpsertFlow};

    let server = TestServer::start().await;
    let client = server.client().await;
    let flow = server
        .storage
        .flows()
        .upsert_flow(UpsertFlow::new("e2e", "retry-bounds"))
        .await
        .unwrap();
    let run = server
        .storage
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(
            flow.id,
            "retry-bounds",
            RunState::running(),
        ))
        .await
        .unwrap();
    for invalid in [
        json!({"max_retries": 4_294_967_297_u64}),
        json!({"max_retries": 1, "attempt": 4_294_967_297_u64}),
    ] {
        let result = client
            .propose_flow_run_state(
                run.id,
                run.version,
                RunState::failed("bad metadata").with_details(invalid),
                None,
            )
            .await;
        assert!(
            result.is_err(),
            "invalid policy must not change state: {result:?}"
        );
    }
    let (decision, _) = client
        .propose_flow_run_state(
            run.id,
            run.version,
            RunState::failed("exhausted").with_details(json!({"max_retries": 1, "attempt": 2})),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(decision, TransitionDecision::Accept { state } if state.state_type == StateType::Failed)
    );
    server.stop().await;
}

#[tokio::test]
async fn e2e_flow_with_retry_logs_and_http_inspection() {
    let server = TestServer::start().await;
    let client = server.client().await;

    let (health_status, health) = server.http_json(Method::GET, "/healthz", None).await;
    assert_eq!(health_status, StatusCode::OK);
    assert_eq!(health["status"], json!("ok"));

    let (ready_status, ready) = server.http_json(Method::GET, "/readyz", None).await;
    assert_eq!(ready_status, StatusCode::OK);
    assert_eq!(ready["backend"], json!("sqlite"));

    let flaky_attempts = Arc::new(AtomicUsize::new(0));
    let attempts_ref = flaky_attempts.clone();

    let exec = FlowRunner::run(
        &client,
        FlowOptions::new("e2e", "retry-and-logs").with_run_name("retry-run-1"),
        move |ctx| async move {
            ctx.log_info("flow started");

            let out1 = ctx
                .run_task(
                    TaskOptions::new("flaky-fetch").with_retries(2, Duration::from_millis(25)),
                    move |tctx| {
                        let counter = attempts_ref.clone();
                        async move {
                            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                            tctx.log_info(format!("attempt {n}"));
                            if n < 3 {
                                Err(format!("transient failure #{n}"))
                            } else {
                                Ok(42u32)
                            }
                        }
                    },
                )
                .await?;
            assert_eq!(out1, TaskOutcome::Executed(42u32));

            let out2 = ctx
                .run_task(TaskOptions::new("summarize"), |tctx| async move {
                    tctx.log_info("summarizing batch 42");
                    Ok::<_, String>("done".to_string())
                })
                .await?;
            assert_eq!(out2, TaskOutcome::Executed("done".to_string()));

            ctx.log_info("flow finished");
            Ok("ok")
        },
    )
    .await
    .expect("flow succeeds");

    assert_eq!(exec.output, "ok");
    assert_eq!(flaky_attempts.load(Ordering::SeqCst), 3);

    let flow_run_id = exec.flow_run_id;
    let (run_status, run_body) = server
        .http_json(
            Method::GET,
            &format!("/api/v1/flow-runs/{flow_run_id}"),
            None,
        )
        .await;
    assert_eq!(run_status, StatusCode::OK);
    assert_eq!(run_body["flow_run"]["state_type"], json!("completed"));
    let tasks = run_body["task_runs"].as_array().expect("task_runs array");
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0]["state_type"], json!("completed"));
    assert_eq!(tasks[0]["attempt"], json!(3));
    assert_eq!(tasks[1]["state_type"], json!("completed"));

    let (tr_status, tr_body) = server
        .http_json(
            Method::GET,
            &format!("/api/v1/flow-runs/{flow_run_id}/transitions"),
            None,
        )
        .await;
    assert_eq!(tr_status, StatusCode::OK);
    let edges: Vec<(Value, Value)> = tr_body["transitions"]
        .as_array()
        .expect("transitions array")
        .iter()
        .map(|t| (t["from_state"].clone(), t["to_state"].clone()))
        .collect();
    assert_eq!(
        edges,
        vec![
            (Value::Null, json!("pending")),
            (json!("pending"), json!("running")),
            (json!("running"), json!("completed")),
        ]
    );

    let (log_status, log_body) = server
        .http_json(
            Method::GET,
            &format!("/api/v1/flow-runs/{flow_run_id}/logs"),
            None,
        )
        .await;
    assert_eq!(log_status, StatusCode::OK);
    let messages: Vec<&str> = log_body["logs"]
        .as_array()
        .expect("logs array")
        .iter()
        .filter_map(|l| l["message"].as_str())
        .collect();
    assert!(messages.contains(&"flow started"));
    assert!(messages.contains(&"attempt 3"));
    assert!(messages.contains(&"summarizing batch 42"));
    assert!(messages.contains(&"flow finished"));

    server.stop().await;
}

#[tokio::test]
async fn e2e_task_cache_hit_skips_execution() {
    let server = TestServer::start().await;
    let client = server.client().await;
    let runs = Arc::new(AtomicUsize::new(0));

    let runs1 = runs.clone();
    let exec1 = FlowRunner::run(
        &client,
        FlowOptions::new("e2e", "cache-flow"),
        move |ctx| async move {
            ctx.run_task(
                TaskOptions::new("expensive-job").with_cache_key("daily-summary-v1"),
                move |tctx| {
                    let c = runs1.clone();
                    async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        tctx.set_data_ref("mem://summary-1");
                        Ok::<_, String>("computed".to_string())
                    }
                },
            )
            .await
        },
    )
    .await
    .expect("first flow");
    assert_eq!(exec1.output, TaskOutcome::Executed("computed".to_string()));
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    let runs2 = runs.clone();
    let exec2 = FlowRunner::run(
        &client,
        FlowOptions::new("e2e", "cache-flow"),
        move |ctx| async move {
            ctx.run_task(
                TaskOptions::new("expensive-job").with_cache_key("daily-summary-v1"),
                move |_tctx| {
                    let c = runs2.clone();
                    async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, String>("should-not-run".to_string())
                    }
                },
            )
            .await
        },
    )
    .await
    .expect("second flow");
    assert_eq!(
        exec2.output,
        TaskOutcome::Cached {
            data_ref: "mem://summary-1".to_string()
        }
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    server.stop().await;
}

#[tokio::test]
async fn e2e_live_cancellation_signal_over_grpc_stream() {
    let server = TestServer::start().await;
    let client = server.client().await;
    let started = Arc::new(Notify::new());
    let started_tx = started.clone();
    let captured_id = Arc::new(tokio::sync::Mutex::new(None));
    let id_slot = captured_id.clone();

    let flow_client = client.clone();
    let flow_task = tokio::spawn(async move {
        FlowRunner::run(
            &flow_client,
            FlowOptions::new("e2e", "cancel-flow"),
            move |ctx| async move {
                *id_slot.lock().await = Some(ctx.flow_run_id());
                ctx.run_task(TaskOptions::new("long-wait"), move |tctx| {
                    let notify = started_tx.clone();
                    async move {
                        notify.notify_one();
                        tctx.cancelled().await;
                        Err::<(), _>("cancelled")
                    }
                })
                .await
            },
        )
        .await
    });

    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .expect("task started waiting");
    let flow_run_id = captured_id.lock().await.expect("captured flow_run_id");

    let (cancel_status, cancel_body) = server
        .http_json(
            Method::POST,
            &format!("/api/v1/flow-runs/{flow_run_id}/cancel"),
            Some(json!({ "reason": "operator requested stop" })),
        )
        .await;
    assert_eq!(cancel_status, StatusCode::OK);
    assert_eq!(cancel_body["flow_run"]["state_type"], json!("cancelling"));

    let flow_res = tokio::time::timeout(Duration::from_secs(3), flow_task)
        .await
        .expect("flow woke up on cancel signal")
        .expect("join ok");
    assert!(matches!(flow_res, Err(SdkError::Cancelled(_))));

    let (_, run_body) = server
        .http_json(
            Method::GET,
            &format!("/api/v1/flow-runs/{flow_run_id}"),
            None,
        )
        .await;
    assert_eq!(run_body["flow_run"]["state_type"], json!("cancelled"));

    // Verify CancellationPropagatorRule blocks starting a new task under the cancelled flow.
    let child = client
        .create_task_run(v1::CreateTaskRunRequest {
            flow_run_id: flow_run_id.to_string(),
            task_key: "late-child".to_string(),
            name: "late-child".to_string(),
            cache_key: None,
            initial_state: Some(RunState::pending().into()),
            attempt: 1,
            upstream_task_run_ids: Vec::new(),
        })
        .await
        .expect("create late task");
    let child_id = child.id.parse().expect("parse task id");
    let (decision, _) = client
        .propose_task_run_state(child_id, child.version, RunState::running(), None)
        .await
        .expect("propose running on late child");
    assert!(matches!(decision, TransitionDecision::Abort { .. }));

    server.stop().await;
}

#[tokio::test]
async fn e2e_concurrency_limit_delays_and_serializes_tasks() {
    let server = TestServer::start().await;
    let client = server.client().await;

    let (limit_status, _) = server
        .http_json(
            Method::POST,
            "/api/v1/concurrency-limits",
            Some(json!({
                "tag": "gpu-slot-1",
                "max_slots": 1,
                "active": true
            })),
        )
        .await;
    assert_eq!(limit_status, StatusCode::OK);

    let active = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::new();
    for i in 0..2 {
        let client = client.clone();
        let active = active.clone();
        let max_seen = max_seen.clone();
        handles.push(tokio::spawn(async move {
            FlowRunner::run(
                &client,
                FlowOptions::new("e2e", "concurrency-flow").with_run_name(format!("gpu-run-{i}")),
                move |ctx| async move {
                    ctx.run_task(
                        TaskOptions::new("gpu-step")
                            .with_concurrency_tag("gpu-slot-1")
                            .with_concurrency_ttl(Duration::from_secs(5))
                            .with_concurrency_retry_after(Duration::from_millis(20)),
                        move |_tctx| {
                            let active = active.clone();
                            let max_seen = max_seen.clone();
                            async move {
                                let now_active = active.fetch_add(1, Ordering::SeqCst) + 1;
                                max_seen.fetch_max(now_active, Ordering::SeqCst);
                                tokio::time::sleep(Duration::from_millis(120)).await;
                                active.fetch_sub(1, Ordering::SeqCst);
                                Ok::<_, String>(())
                            }
                        },
                    )
                    .await
                },
            )
            .await
            .expect("gpu flow succeeded")
        }));
    }

    for h in handles {
        let _ = h.await.expect("join gpu flow");
    }

    assert_eq!(
        max_seen.load(Ordering::SeqCst),
        1,
        "max_slots=1 must strictly serialize task execution"
    );

    let limit = server
        .storage
        .leases()
        .get_concurrency_limit_by_tag("gpu-slot-1")
        .await
        .expect("fetch limit")
        .expect("limit exists");
    assert_eq!(
        limit.active_slots, 0,
        "all leases must be released after tasks complete"
    );

    server.stop().await;
}
