//! Dual-backend storage conformance test suite.
//!
//! Identical assertions execute against:
//! - File-backed SQLite (`WAL` mode + physical read/write pool split)
//! - In-memory SQLite (`:memory:`)
//! - Real PostgreSQL 17 (`--ignored`, enabled via `RUSTFLOW_TEST_POSTGRES_URL`)

use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;

use chrono::Duration;
use rustflow_core::{
    AcquireLeaseOutcome, AcquireLeaseRequest, ActionSpec, ApplyFlowRunState, ApplyTaskRunState,
    AutomationBucket, AutomationId, CollisionStrategy, CreateFlowRun, CreateTaskRun, Event,
    EventFilter, EventId, FlowId, FlowRunFilter, FlowRunId, LogEntry, Pagination, RegisterWorker,
    RunKind, RunState, RustflowError, Schedule, StateType, TaskRunId, TriggerSpec,
    UpsertAutomation, UpsertConcurrencyLimit, UpsertDeployment, UpsertFlow, UpsertVariable,
    UpsertWorkPool, UpsertWorkQueue, WorkPoolId, now_utc,
};
use rustflow_storage::{
    FlowRunCreation, PostgresStorage, ScheduledTrigger, SqliteStorage, StorageBackend, WorkClaim,
    plan_deployment_run,
};
use serde_json::json;
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, Executor, PgPool};
use tempfile::TempDir;
use tokio::task::JoinSet;
use uuid::Uuid;

#[path = "conformance/claim_contention.rs"]
mod claim_contention;
#[path = "conformance/gpu.rs"]
mod gpu;

#[path = "conformance/checkpoints.rs"]
mod checkpoints;
#[path = "conformance/waits.rs"]
mod waits;

async fn run_full_conformance_suite(backend: Arc<dyn StorageBackend>) {
    backend.health_check().await.expect("health check passes");
    checkpoints::exercise(backend.clone()).await;
    waits::exercise(backend.clone()).await;
    assert_eq!(backend.overview().await.unwrap(), Default::default());

    check_durable_claims(backend.as_ref()).await;
    conformance_flow_and_work_pool_upsert(backend.clone()).await;
    conformance_flow_run_lifecycle_idempotency_and_filters(backend.clone()).await;
    conformance_optimistic_locking_version_conflict(backend.clone()).await;
    conformance_task_run_lifecycle_and_cas(backend.clone()).await;
    conformance_concurrency_lease_high_contention(backend.clone()).await;
    conformance_lease_renewal_and_expiration_reaping(backend.clone()).await;
    conformance_atomic_work_claiming_no_duplicates(backend.clone()).await;
    conformance_logs_batch_and_task_cache_lookup(backend.clone()).await;
    archive_rechecks_payloads_and_preserves_replay_fences(backend.clone()).await;
    conformance_deployments_and_workers_lifecycle(backend.clone()).await;
    conformance_events_and_automations_buckets(backend.clone()).await;
    conformance_variables_and_atomic_reactive_bucket(backend.clone()).await;
    conformance_work_queues_decay_and_deployment_limits(backend.clone()).await;
    conformance_audit_lease_fixes(backend.clone()).await;
    conformance_audit_storage_hardening(backend.clone()).await;
    conformance_artifacts_dag_logs_blocks_governance(backend.clone()).await;
    conformance_resilience_recovery_queries(backend.clone()).await;
    conformance_gpu_heartbeat(backend.clone()).await;
    gpu::leases(backend.clone()).await;
    conformance_worker_capacity_across_streams(backend.clone()).await;
    conformance_deployment_claim(backend.clone()).await;
    conformance_deployment_collisions(backend.clone()).await;
    conformance_automation_dedup_and_saturated_queue_claiming(backend.clone()).await;
    conformance_atomic_reactive_trigger_and_event_dedup(backend.clone()).await;
    conformance_overview(backend.as_ref()).await;
    waits::wake_pages(backend.as_ref()).await;
    conformance_activity(backend.as_ref()).await;
    concurrent_idempotent_inserts(backend.clone(), backend).await;
}

async fn conformance_activity(storage: &dyn StorageBackend) {
    let flow = storage
        .flows()
        .upsert_flow(UpsertFlow::new("charts", "activity"))
        .await
        .unwrap();
    let repo = storage.flow_runs();
    let from = now_utc();
    for i in 0..120 {
        let state = if matches!(i, 2 | 66 | 117) {
            RunState::failed("sample failure")
        } else {
            RunState::completed()
        };
        let mut cmd = CreateFlowRun::new(flow.id, format!("sample-{i}"), state);
        if i == 2 {
            cmd.parameters =
                serde_json::json!({"execution_id":"batch_%002","secret":"unsearchable"});
        }
        repo.create_flow_run(cmd).await.unwrap();
    }
    let before = now_utc() + Duration::microseconds(1);
    let snapshot = repo.run_activity(Some(from), before).await.unwrap();
    assert_eq!(snapshot.buckets.len(), 12);
    assert_eq!(
        snapshot
            .buckets
            .iter()
            .flat_map(|b| b.values())
            .sum::<i64>(),
        120
    );
    assert_eq!(
        snapshot
            .buckets
            .iter()
            .filter_map(|b| b.get("failed"))
            .sum::<i64>(),
        3
    );
    let mut scope = rustflow_storage::HistoryScope {
        search: None,
        created_from: Some(from),
        created_before: Some(before),
    };
    let filter = FlowRunFilter {
        state_types: Some(vec![StateType::Failed]),
        ..Default::default()
    };
    let rows = repo
        .history_page(&filter, Pagination::default(), &scope)
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    for (term, expected) in [
        ("Sample-2", 1),
        ("charts/ACTIVity", 3),
        ("batch_%002", 1),
        ("batch___02", 0),
        ("unsearchable", 0),
        ("   ", 3),
        ("SAMPLE-10", 0),
    ] {
        scope.search = Some(term.to_owned());
        let hits = repo
            .history_page(&filter, Pagination::default(), &scope)
            .await
            .unwrap();
        assert_eq!(hits.len(), expected, "{term}");
    }
    scope.search = Some(rows[2].id.to_string().to_uppercase());
    assert_eq!(
        repo.history_page(&filter, Pagination::default(), &scope)
            .await
            .unwrap()
            .len(),
        1
    );
    scope.search = None;
    scope.created_before = Some(rows[2].created_at);
    assert!(
        repo.history_page(&filter, Pagination::default(), &scope)
            .await
            .unwrap()
            .is_empty()
    );
    let all = repo.run_activity(None, before).await.unwrap();
    assert!(all.buckets.iter().flat_map(|b| b.values()).sum::<i64>() >= 120);
}

async fn conformance_overview(storage: &dyn StorageBackend) {
    let initial = storage.overview().await.unwrap();
    let now = now_utc();
    for i in (0..55).rev() {
        let mut cmd = UpsertWorkPool::new(format!("000-overview-{i:02}"), "process");
        cmd.paused = i == 1;
        let pool = storage.work_pools().upsert_work_pool(cmd).await.unwrap();
        if i != 0 && i != 54 {
            continue;
        }
        for status in ["online", "draining", "offline"] {
            let worker = storage
                .workers()
                .register_worker(RegisterWorker::new(pool.id, status), now)
                .await
                .unwrap();
            storage
                .workers()
                .heartbeat_worker(worker.id, status, now)
                .await
                .unwrap();
        }
    }
    for i in 0..102 {
        storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: format!("overview-rule-{i}"),
                enabled: i != 0,
                trigger: TriggerSpec::Proactive {
                    after_event_prefix: "start".into(),
                    expect_event_prefix: "done".into(),
                    resource_kind: None,
                    within_ms: 1000,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "info".into(),
                    message: "test".into(),
                }],
            })
            .await
            .unwrap();
    }
    let result = storage.overview().await.unwrap();
    let page = Pagination::new(7, 50);
    let listed = storage
        .work_pools()
        .list_work_pool_summaries(page)
        .await
        .unwrap();
    assert_eq!(listed[0].name, "000-overview-50");
    assert_eq!(
        listed,
        storage
            .work_pools()
            .list_work_pools(page)
            .await
            .unwrap()
            .into_iter()
            .map(rustflow_storage::WorkPoolSummary::from)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        result.enabled_automation_count,
        initial.enabled_automation_count + 101
    );
    assert_eq!(result.work_pool_count, initial.work_pool_count + 55);
    assert_eq!(result.online_worker_count, initial.online_worker_count + 2);
    assert_eq!(result.work_pools.len(), 5);
    for (i, p) in result.work_pools.iter().enumerate() {
        assert_eq!(p.name, format!("000-overview-{i:02}"));
        assert_eq!(p.paused, i == 1);
        assert_eq!(p.pool_type, "process");
        assert_eq!(
            storage.work_pools().get_work_pool(p.id).await.unwrap().name,
            p.name
        );
        let counts = if i == 0 { (3, 1, 1) } else { (0, 0, 0) };
        assert_eq!((p.workers, p.online, p.draining), counts);
    }
}

async fn concurrent_work_registration(left: &dyn StorageBackend, right: &dyn StorageBackend) {
    let defaults = UpsertWorkPool::new("pool-race", "process");
    let mut configured = UpsertWorkPool::new("pool-race", "docker");
    configured.base_job_template = json!({"image":"owner:1"});
    configured.paused = true;
    let (first, second, owner) = tokio::join!(
        left.work_pools().get_or_create_work_pool(defaults.clone()),
        right.work_pools().get_or_create_work_pool(defaults.clone()),
        left.work_pools().upsert_work_pool(configured),
    );
    let owner = owner.unwrap();
    assert_eq!(first.unwrap().id, owner.id);
    assert_eq!(second.unwrap().id, owner.id);
    assert_eq!(
        right
            .work_pools()
            .get_or_create_work_pool(defaults)
            .await
            .unwrap(),
        owner
    );
    assert_eq!(
        left.work_pools().get_work_pool(owner.id).await.unwrap(),
        owner
    );

    let defaults = UpsertWorkQueue::new(owner.id, "priority");
    let mut configured = defaults.clone();
    configured.priority = 7;
    configured.concurrency_limit = Some(3);
    configured.paused = true;
    configured.description = Some("managed by operator".into());
    let (first, second, queue) = tokio::join!(
        left.work_queues()
            .get_or_create_work_queue(defaults.clone()),
        right.work_queues().get_or_create_work_queue(defaults),
        right.work_queues().upsert_work_queue(configured),
    );
    let queue = queue.unwrap();
    assert_eq!(first.unwrap().id, queue.id);
    assert_eq!(second.unwrap().id, queue.id);
    let padded = UpsertWorkQueue::new(owner.id, " priority ");
    assert_eq!(
        left.work_queues()
            .get_or_create_work_queue(padded)
            .await
            .unwrap(),
        queue
    );
    assert_eq!(
        right.work_queues().get_work_queue(queue.id).await.unwrap(),
        queue
    );

    let other = left
        .work_pools()
        .get_or_create_work_pool(UpsertWorkPool::new("other-race", "process"))
        .await
        .unwrap();
    let other_queue = left
        .work_queues()
        .get_or_create_work_queue(UpsertWorkQueue::new(other.id, "priority"))
        .await
        .unwrap();
    assert_ne!(queue.id, other_queue.id);
    assert_eq!(other_queue.work_pool_id, other.id);
    assert!(!other_queue.paused);
}

async fn concurrent_idempotent_inserts(
    left: Arc<dyn StorageBackend>,
    right: Arc<dyn StorageBackend>,
) {
    let labels = json!({"team": "owner"});
    let explicit = UpsertFlow::new("core", "registration-race").with_labels(labels.clone());
    let (first, second, owner) = tokio::join!(
        left.flows().get_or_create_flow("core", "registration-race"),
        right
            .flows()
            .get_or_create_flow("core", "registration-race"),
        right.flows().upsert_flow(explicit),
    );
    let owner = owner.unwrap();
    assert_eq!(first.unwrap().id, owner.id);
    assert_eq!(second.unwrap().id, owner.id);
    assert_eq!(left.flows().get_flow(owner.id).await.unwrap(), owner);
    assert_eq!(owner.labels, labels);

    concurrent_work_registration(left.as_ref(), right.as_ref()).await;

    let flow = left
        .flows()
        .upsert_flow(UpsertFlow::new("core", "idempotent-race"))
        .await
        .unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(16));
    let mut tasks = JoinSet::new();
    for i in 0..16 {
        let storage = if i % 2 == 0 {
            left.clone()
        } else {
            right.clone()
        };
        let barrier = barrier.clone();
        let mut cmd = CreateFlowRun::new(flow.id, format!("attempt-{i}"), RunState::pending());
        cmd.idempotency_key = Some("shared-creation-key".into());
        tasks.spawn(async move {
            barrier.wait().await;
            storage
                .flow_runs()
                .create_flow_run_with_outcome(cmd)
                .await
                .unwrap()
        });
    }
    let mut created = 0;
    let mut results = HashSet::new();
    while let Some(task) = tasks.join_next().await {
        let outcome = task.unwrap();
        created += usize::from(matches!(outcome, FlowRunCreation::Created(_)));
        let run = outcome.into_run();
        results.insert((run.id, run.name));
    }
    assert_eq!(created, 1);
    assert_eq!(results.len(), 1);
    let run_id = results.into_iter().next().unwrap().0;
    let transitions = left
        .flow_runs()
        .list_state_transitions(RunKind::Flow, run_id.into_uuid())
        .await
        .unwrap();
    assert_eq!(transitions.len(), 1);
    // Missing keys never deduplicate.
    for _ in 0..2 {
        let cmd = CreateFlowRun::new(flow.id, "without-key", RunState::pending());
        assert!(matches!(
            left.flow_runs()
                .create_flow_run_with_outcome(cmd)
                .await
                .unwrap(),
            FlowRunCreation::Created(_)
        ));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_independent_writers_share_idempotency() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("idempotency.db");
    let left = Arc::new(SqliteStorage::connect(&path, 2, 5000, true).await.unwrap());
    let right = Arc::new(SqliteStorage::connect(&path, 2, 5000, false).await.unwrap());
    concurrent_idempotent_inserts(left, right).await;
}

async fn conformance_flow_and_work_pool_upsert(backend: Arc<dyn StorageBackend>) {
    let flow1 = backend
        .flows()
        .upsert_flow(UpsertFlow::new("analytics", "daily-etl").with_labels(json!({ "env": "dev" })))
        .await
        .expect("insert flow");
    let flow2 = backend
        .flows()
        .upsert_flow(
            UpsertFlow::new("analytics", "daily-etl").with_labels(json!({ "env": "prod" })),
        )
        .await
        .expect("upsert existing flow");
    assert_eq!(flow1.id, flow2.id);
    assert_eq!(flow2.labels, json!({ "env": "prod" }));

    let registered = backend
        .flows()
        .get_or_create_flow("analytics", "daily-etl")
        .await
        .unwrap();
    assert_eq!(registered, flow2);
    let other = backend
        .flows()
        .get_or_create_flow("other", "daily-etl")
        .await
        .unwrap();
    assert_ne!(other.id, registered.id);
    assert_eq!(other.labels, json!({}));
    assert_eq!(backend.flows().get_flow(other.id).await.unwrap(), other);

    let fetched = backend
        .flows()
        .get_flow(flow1.id)
        .await
        .expect("get flow by id");
    assert_eq!(fetched.name, "daily-etl");

    let by_name = backend
        .flows()
        .get_flow_by_name("analytics", "daily-etl")
        .await
        .expect("lookup by name")
        .expect("flow exists");
    assert_eq!(by_name.id, flow1.id);

    let missing_flow = backend.flows().get_flow(FlowId::new()).await;
    assert!(matches!(missing_flow, Err(RustflowError::NotFound { .. })));

    let pool1 = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("default-process", "process"))
        .await
        .expect("insert work pool");
    let mut updated_pool = UpsertWorkPool::new("default-process", "process");
    updated_pool.paused = true;
    updated_pool.base_job_template = json!({ "command": "python" });
    let pool2 = backend
        .work_pools()
        .upsert_work_pool(updated_pool)
        .await
        .expect("upsert work pool");
    assert_eq!(pool1.id, pool2.id);
    assert!(pool2.paused);
    assert_eq!(pool2.base_job_template, json!({ "command": "python" }));

    for invalid in [
        UpsertWorkPool::new("  ", "process"),
        UpsertWorkPool::new("default-process", "\t"),
        UpsertWorkPool {
            base_job_template: json!([]),
            ..UpsertWorkPool::new("default-process", "docker")
        },
    ] {
        assert!(matches!(
            backend.work_pools().upsert_work_pool(invalid.clone()).await,
            Err(RustflowError::InvalidInput(_))
        ));
        assert!(matches!(
            backend.work_pools().get_or_create_work_pool(invalid).await,
            Err(RustflowError::InvalidInput(_))
        ));
    }
    assert_eq!(
        backend.work_pools().get_work_pool(pool2.id).await.unwrap(),
        pool2
    );

    for invalid in [
        UpsertDeployment::new(flow2.id, "  "),
        UpsertDeployment {
            parameter_schema: json!([]),
            paused: true,
            ..UpsertDeployment::new(flow2.id, "malformed-schema")
        },
    ] {
        assert!(matches!(
            backend.deployments().upsert_deployment(invalid).await,
            Err(RustflowError::InvalidInput(_))
        ));
    }

    let missing_pool = backend.work_pools().get_work_pool(WorkPoolId::new()).await;
    assert!(matches!(missing_pool, Err(RustflowError::NotFound { .. })));
}

async fn conformance_flow_run_lifecycle_idempotency_and_filters(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("core", "lifecycle-flow"))
        .await
        .expect("upsert flow");
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("lifecycle-pool", "process"))
        .await
        .expect("upsert pool");

    let t0 = now_utc();
    let mut create_cmd = CreateFlowRun::new(flow.id, "run-alpha", RunState::scheduled(Some(t0)));
    create_cmd.work_pool_id = Some(pool.id);
    create_cmd.parameters = json!({ "batch": 42 });
    create_cmd.idempotency_key = Some("idem-lifecycle-1".to_string());

    let run = backend
        .flow_runs()
        .create_flow_run(create_cmd.clone())
        .await
        .expect("create flow run");
    let duplicate = backend
        .flow_runs()
        .create_flow_run(create_cmd)
        .await
        .expect("idempotent re-create");
    assert_eq!(run.id, duplicate.id);
    assert_eq!(run.version, 1);
    assert_eq!(run.state_type, StateType::Scheduled);
    assert!(run.start_time.is_none());
    assert!(run.end_time.is_none());

    // Create a second run scheduled far in the future to validate scheduled_before filtering.
    let mut future_cmd = CreateFlowRun::new(
        flow.id,
        "run-future",
        RunState::scheduled(Some(t0 + Duration::hours(2))),
    );
    future_cmd.work_pool_id = Some(pool.id);
    let future_run = backend
        .flow_runs()
        .create_flow_run(future_cmd)
        .await
        .expect("create future run");

    let filtered = backend
        .flow_runs()
        .list_flow_runs(
            &FlowRunFilter {
                flow_id: Some(flow.id),
                work_pool_id: Some(pool.id),
                state_types: Some(vec![StateType::Scheduled]),
                scheduled_before: Some(t0 + Duration::seconds(5)),
                ..FlowRunFilter::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("filter flow runs");
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id, run.id);

    // Empty state_types filter yields empty result cleanly.
    let empty = backend
        .flow_runs()
        .list_flow_runs(
            &FlowRunFilter {
                state_types: Some(Vec::new()),
                ..FlowRunFilter::default()
            },
            Pagination::default(),
        )
        .await
        .expect("empty filter");
    assert!(empty.is_empty());

    // Full lifecycle transitions: Scheduled -> Pending -> Running -> Completed.
    let run = backend
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: run.id,
            expected_version: 1,
            state: RunState::pending(),
            reason: Some("picked up".to_string()),
        })
        .await
        .expect("pending");
    assert_eq!(run.version, 2);
    assert!(run.start_time.is_none());

    let run = backend
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: run.id,
            expected_version: 2,
            state: RunState::running(),
            reason: Some("worker started".to_string()),
        })
        .await
        .expect("running");
    assert_eq!(run.version, 3);
    assert!(run.start_time.is_some());
    assert!(run.end_time.is_none());

    let run = backend
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: run.id,
            expected_version: 3,
            state: RunState::completed().with_message("all done"),
            reason: Some("finished".to_string()),
        })
        .await
        .expect("completed");
    assert_eq!(run.version, 4);
    assert!(run.start_time.is_some());
    assert!(run.end_time.is_some());
    assert_eq!(run.state_message.as_deref(), Some("all done"));

    let transitions = backend
        .flow_runs()
        .list_state_transitions(RunKind::Flow, run.id.into_uuid())
        .await
        .expect("list transitions");
    let edges: Vec<(Option<StateType>, StateType)> = transitions
        .iter()
        .map(|t| (t.from_state, t.to_state))
        .collect();
    assert_eq!(
        edges,
        vec![
            (None, StateType::Scheduled),
            (Some(StateType::Scheduled), StateType::Pending),
            (Some(StateType::Pending), StateType::Running),
            (Some(StateType::Running), StateType::Completed),
        ]
    );

    // Pagination check across both runs in this flow.
    let page = backend
        .flow_runs()
        .list_flow_runs(
            &FlowRunFilter {
                flow_id: Some(flow.id),
                ..FlowRunFilter::default()
            },
            Pagination::new(1, 0),
        )
        .await
        .expect("paginated list");
    assert_eq!(page.len(), 1);
    assert!(page[0].id == run.id || page[0].id == future_run.id);

    let missing = backend.flow_runs().get_flow_run(FlowRunId::new()).await;
    assert!(matches!(missing, Err(RustflowError::NotFound { .. })));
}

async fn conformance_optimistic_locking_version_conflict(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("core", "cas-flow"))
        .await
        .expect("upsert flow");
    let run = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(flow.id, "cas-run", RunState::pending()))
        .await
        .expect("create flow run");

    let mut set = JoinSet::new();
    for i in 0..10 {
        let backend = backend.clone();
        let run_id = run.id;
        set.spawn(async move {
            backend
                .flow_runs()
                .apply_flow_run_state(ApplyFlowRunState {
                    flow_run_id: run_id,
                    expected_version: 1,
                    state: RunState::running().with_message(format!("contender-{i}")),
                    reason: Some(format!("race-{i}")),
                })
                .await
        });
    }

    let mut succeeded = 0usize;
    let mut version_conflicts = 0usize;
    while let Some(res) = set.join_next().await {
        match res.expect("task join") {
            Ok(updated) => {
                assert_eq!(updated.version, 2);
                succeeded += 1;
            }
            Err(RustflowError::VersionMismatch {
                entity: "flow_run",
                expected: 1,
                actual: 2,
                ..
            }) => {
                version_conflicts += 1;
            }
            Err(other) => panic!("unexpected error in CAS race: {other}"),
        }
    }

    assert_eq!(
        succeeded, 1,
        "exactly one contender must win version 1 -> 2"
    );
    assert_eq!(
        version_conflicts, 9,
        "all other contenders must see VersionMismatch"
    );

    let transitions = backend
        .flow_runs()
        .list_state_transitions(RunKind::Flow, run.id.into_uuid())
        .await
        .expect("list transitions");
    // Initial creation transition + exactly 1 winning transition.
    assert_eq!(transitions.len(), 2);
}

async fn conformance_task_run_lifecycle_and_cas(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("core", "task-flow"))
        .await
        .expect("upsert flow");
    let flow_run = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(
            flow.id,
            "parent-run",
            RunState::running(),
        ))
        .await
        .expect("create flow run");

    let task1 = backend
        .task_runs()
        .create_task_run(CreateTaskRun::new(
            flow_run.id,
            "extract",
            "extract-1",
            RunState::pending(),
        ))
        .await
        .expect("create task1");
    let task2 = backend
        .task_runs()
        .create_task_run(CreateTaskRun::new(
            flow_run.id,
            "transform",
            "transform-1",
            RunState::pending(),
        ))
        .await
        .expect("create task2");

    let tasks = backend
        .task_runs()
        .list_task_runs_by_flow_run(flow_run.id)
        .await
        .expect("list tasks");
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0].id, task1.id);
    assert_eq!(tasks[1].id, task2.id);

    let running = backend
        .task_runs()
        .apply_task_run_state(ApplyTaskRunState {
            task_run_id: task1.id,
            expected_version: 1,
            state: RunState::running(),
            reason: None,
            attempt: None,
        })
        .await
        .expect("task1 running");
    assert_eq!(running.version, 2);
    assert!(running.start_time.is_some());

    let conflict = backend
        .task_runs()
        .apply_task_run_state(ApplyTaskRunState {
            task_run_id: task1.id,
            expected_version: 1,
            state: RunState::completed(),
            reason: None,
            attempt: None,
        })
        .await;
    assert!(matches!(
        conflict,
        Err(RustflowError::VersionMismatch {
            entity: "task_run",
            expected: 1,
            actual: 2,
            ..
        })
    ));

    let completed = backend
        .task_runs()
        .apply_task_run_state(ApplyTaskRunState {
            task_run_id: task1.id,
            expected_version: 2,
            state: RunState::completed(),
            reason: Some("ok".to_string()),
            attempt: Some(2),
        })
        .await
        .expect("task1 completed");
    assert!(completed.end_time.is_some());
    assert_eq!(completed.attempt, 2);

    let task_transitions = backend
        .flow_runs()
        .list_state_transitions(RunKind::Task, task1.id.into_uuid())
        .await
        .expect("task transitions");
    assert_eq!(task_transitions.len(), 3);

    let flow_transitions = backend
        .flow_runs()
        .list_state_transitions(RunKind::Flow, flow_run.id.into_uuid())
        .await
        .expect("flow transitions");
    assert_eq!(flow_transitions.len(), 1);

    let missing_task = backend.task_runs().get_task_run(TaskRunId::new()).await;
    assert!(matches!(missing_task, Err(RustflowError::NotFound { .. })));
}

async fn conformance_concurrency_lease_high_contention(backend: Arc<dyn StorageBackend>) {
    let tag = "high-contention-gpu";
    let limit = backend
        .leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit::new(tag, 3))
        .await
        .expect("upsert limit");
    assert_eq!(limit.max_slots, 3);
    assert_eq!(limit.active_slots, 0);

    let extra_tag = "high-contention-io";
    backend
        .leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit::new(extra_tag, 8))
        .await
        .expect("upsert extra limit");

    let listed = backend
        .leases()
        .list_concurrency_limits(Pagination::new(50, 0))
        .await
        .expect("list limits");
    let listed_tags: Vec<&str> = listed.iter().map(|l| l.tag.as_str()).collect();
    assert!(listed_tags.contains(&tag));
    assert!(listed_tags.contains(&extra_tag));
    let gpu_entry = listed.iter().find(|l| l.tag == tag).expect("gpu entry");
    assert_eq!(gpu_entry.max_slots, 3);
    assert_eq!(gpu_entry.active_slots, 0);
    assert!(gpu_entry.active);

    let paged_first = backend
        .leases()
        .list_concurrency_limits(Pagination::new(1, 0))
        .await
        .expect("list page 1");
    let paged_second = backend
        .leases()
        .list_concurrency_limits(Pagination::new(1, 1))
        .await
        .expect("list page 2");
    assert_eq!(paged_first.len(), 1);
    assert_eq!(paged_second.len(), 1);
    assert_ne!(paged_first[0].tag, paged_second[0].tag);
    assert!(paged_first[0].tag < paged_second[0].tag);

    // Unknown and inactive tag checks.
    let missing = backend
        .leases()
        .acquire_lease(
            AcquireLeaseRequest {
                tag: "does-not-exist".to_string(),
                holder_id: "h0".to_string(),
                slots: 1,
                ttl_ms: 10_000,
            },
            now_utc(),
        )
        .await
        .expect("acquire missing tag");
    assert_eq!(missing, AcquireLeaseOutcome::NotFound);

    let now = now_utc();
    let mut set = JoinSet::new();
    for i in 0..60 {
        let backend = backend.clone();
        set.spawn(async move {
            backend
                .leases()
                .acquire_lease(
                    AcquireLeaseRequest {
                        tag: tag.to_string(),
                        holder_id: format!("worker-{i}"),
                        slots: 1,
                        ttl_ms: 60_000,
                    },
                    now,
                )
                .await
        });
    }

    let mut acquired = Vec::new();
    let mut exhausted = 0usize;
    while let Some(res) = set.join_next().await {
        match res.expect("task join").expect("acquire result") {
            AcquireLeaseOutcome::Acquired(lease) => acquired.push(lease),
            AcquireLeaseOutcome::Exhausted { max_slots, .. } => {
                assert_eq!(max_slots, 3);
                exhausted += 1;
            }
            other => panic!("unexpected lease outcome: {other:?}"),
        }
    }

    assert_eq!(acquired.len(), 3, "limit must never be breached");
    assert_eq!(exhausted, 57);

    let after = backend
        .leases()
        .get_concurrency_limit_by_tag(tag)
        .await
        .expect("fetch limit")
        .expect("limit exists");
    assert_eq!(after.active_slots, 3);

    // Release once succeeds; double-release is a safe no-op.
    let first_id = acquired[0].id;
    assert!(
        backend
            .leases()
            .release_lease(first_id)
            .await
            .expect("first release")
    );
    assert!(
        !backend
            .leases()
            .release_lease(first_id)
            .await
            .expect("double release")
    );

    let after_release = backend
        .leases()
        .get_concurrency_limit_by_tag(tag)
        .await
        .expect("fetch limit")
        .expect("limit exists");
    assert_eq!(after_release.active_slots, 2);

    // Re-acquiring 1 slot succeeds and brings active_slots back to 3.
    let reacquired = backend
        .leases()
        .acquire_lease(
            AcquireLeaseRequest {
                tag: tag.to_string(),
                holder_id: "replacement-worker".to_string(),
                slots: 1,
                ttl_ms: 60_000,
            },
            now,
        )
        .await
        .expect("reacquire");
    assert!(matches!(reacquired, AcquireLeaseOutcome::Acquired(_)));

    let final_limit = backend
        .leases()
        .get_concurrency_limit_by_tag(tag)
        .await
        .expect("fetch limit")
        .expect("limit exists");
    assert_eq!(final_limit.active_slots, 3);
}

async fn conformance_lease_renewal_and_expiration_reaping(backend: Arc<dyn StorageBackend>) {
    let tag = "reap-test-pool";
    backend
        .leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit::new(tag, 2))
        .await
        .expect("upsert limit");

    let t0 = now_utc();
    let short_lease = match backend
        .leases()
        .acquire_lease(
            AcquireLeaseRequest {
                tag: tag.to_string(),
                holder_id: "short".to_string(),
                slots: 1,
                ttl_ms: 10_000,
            },
            t0,
        )
        .await
        .expect("short lease")
    {
        AcquireLeaseOutcome::Acquired(lease) => lease,
        other => panic!("expected acquired short lease, got {other:?}"),
    };

    let long_lease = match backend
        .leases()
        .acquire_lease(
            AcquireLeaseRequest {
                tag: tag.to_string(),
                holder_id: "long".to_string(),
                slots: 1,
                ttl_ms: 60_000,
            },
            t0,
        )
        .await
        .expect("long lease")
    {
        AcquireLeaseOutcome::Acquired(lease) => lease,
        other => panic!("expected acquired long lease, got {other:?}"),
    };

    let renewed = backend
        .leases()
        .renew_lease(
            long_lease.id,
            t0 + Duration::seconds(120),
            t0 + Duration::seconds(5),
        )
        .await
        .expect("renew live lease");
    assert_eq!(renewed.expires_at, t0 + Duration::seconds(120));

    // A slower request from an earlier heartbeat must not undo an extension.
    let delayed = backend
        .leases()
        .renew_lease(
            long_lease.id,
            t0 + Duration::seconds(20),
            t0 + Duration::seconds(1),
        )
        .await
        .expect("late renewal of live lease");
    assert_eq!(delayed.expires_at, renewed.expires_at);

    for ttl in [
        Duration::microseconds(999),
        Duration::milliseconds(rustflow_core::MAX_LEASE_TTL_MS) + Duration::microseconds(1),
    ] {
        let invalid = backend
            .leases()
            .renew_lease(long_lease.id, t0 + ttl, t0)
            .await;
        assert!(matches!(invalid, Err(RustflowError::InvalidInput(_))));
    }

    let t_later = t0 + Duration::seconds(30);
    let expired_renew = backend
        .leases()
        .renew_lease(short_lease.id, t_later + Duration::seconds(60), t_later)
        .await;
    assert!(matches!(expired_renew, Err(RustflowError::Conflict(_))));

    let summary = backend
        .leases()
        .reap_expired_leases(t_later)
        .await
        .expect("reap expired leases");
    assert_eq!(summary.reaped_leases, 1);
    assert_eq!(summary.released_slots, 1);
    let missing = backend
        .leases()
        .renew_lease(short_lease.id, t_later + Duration::seconds(60), t_later)
        .await;
    assert!(matches!(missing, Err(RustflowError::NotFound { .. })));

    let limit = backend
        .leases()
        .get_concurrency_limit_by_tag(tag)
        .await
        .expect("get limit")
        .expect("exists");
    assert_eq!(limit.active_slots, 1);

    let replacement = backend
        .leases()
        .acquire_lease(
            AcquireLeaseRequest {
                tag: tag.to_string(),
                holder_id: "new-holder".to_string(),
                slots: 1,
                ttl_ms: 30_000,
            },
            t_later,
        )
        .await
        .expect("acquire freed slot");
    assert!(matches!(replacement, AcquireLeaseOutcome::Acquired(_)));
}

async fn conformance_deployment_collisions(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("core", "collisions"))
        .await
        .unwrap();
    let mut dep = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            concurrency_limit: Some(2),
            collision_strategy: CollisionStrategy::CancelNew,
            ..UpsertDeployment::new(flow.id, "collisions")
        })
        .await
        .unwrap();
    let runs = backend.flow_runs();
    assert!(!runs.deployment_at_capacity(dep.id, 1).await.unwrap());

    let ts = dep.created_at;
    let scheduled = ScheduledTrigger {
        scheduled_at: ts,
        created_at: Some(ts),
    };
    let mut active = Vec::new();
    for (name, mut state) in [
        ("completed", RunState::completed()),
        ("cancelling", RunState::cancelling()),
        ("scheduled", RunState::scheduled(Some(ts))),
        ("pending", RunState::pending()),
        ("running", RunState::running()),
    ] {
        state.scheduled_time = Some(ts - Duration::seconds(1));
        let mut cmd = CreateFlowRun::new(flow.id, name, state);
        cmd.deployment_id = Some(dep.id);
        let run = runs.create_flow_run(cmd).await.unwrap();
        if matches!(run.state_type, StateType::Pending | StateType::Running) {
            active.push((run.id, run.version));
        }
    }
    for (cap, expected) in [(1, true), (2, true), (3, false), (i64::MAX, false)] {
        assert_eq!(
            runs.deployment_at_capacity(dep.id, cap).await.unwrap(),
            expected
        );
        dep.concurrency_limit = Some(cap);
        for origin in [None, Some(scheduled)] {
            let plan = plan_deployment_run(runs, &dep, origin).await.unwrap();
            assert!(plan.superseded.is_empty());
            if expected {
                assert_eq!(plan.initial_state.state_type, StateType::Cancelled);
                assert_eq!(
                    plan.initial_state.scheduled_time,
                    origin.map(|s| s.scheduled_at)
                );
            } else {
                assert_eq!(plan.initial_state.state_type, StateType::Scheduled);
            }
        }
    }
    dep.collision_strategy = CollisionStrategy::CancelOld;
    for (cap, count) in [(1, 2), (2, 1), (3, 0), (i64::MAX, 0)] {
        dep.concurrency_limit = Some(cap);
        for origin in [None, Some(scheduled)] {
            let plan = plan_deployment_run(runs, &dep, origin).await.unwrap();
            assert_eq!(plan.initial_state.state_type, StateType::Scheduled);
            let actual: Vec<_> = plan
                .superseded
                .iter()
                .map(|row| (row.id, row.version))
                .collect();
            assert_eq!(actual, active[..count]);
        }
    }
    // A later slot and a newer run with the very same scheduled timestamp
    // count towards capacity, but are both protected from this trigger.
    for offset in [1, 0] {
        let mut state = RunState::running();
        state.scheduled_time = Some(ts + Duration::seconds(offset));
        let mut cmd = CreateFlowRun::new(flow.id, format!("slot-{offset}"), state);
        cmd.deployment_id = Some(dep.id);
        runs.create_flow_run(cmd).await.unwrap();
    }
    let tie = ScheduledTrigger {
        scheduled_at: ts,
        created_at: Some(ts - Duration::seconds(1)),
    };
    let old = runs.superseded_runs(dep.id, 1, Some(tie)).await.unwrap();
    assert_eq!(
        old.iter()
            .map(|row| (row.id, row.version))
            .collect::<Vec<_>>(),
        active
    );
    let new_slot = ScheduledTrigger {
        scheduled_at: ts,
        created_at: None,
    };
    assert_eq!(
        runs.superseded_runs(dep.id, 1, Some(new_slot))
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        runs.superseded_runs(dep.id, 1, None).await.unwrap().len(),
        4
    );
}

async fn conformance_deployment_claim(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("core", "shared-serve"))
        .await
        .unwrap();
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("shared-serve", "process"))
        .await
        .unwrap();
    let queue = backend
        .work_queues()
        .upsert_work_queue(UpsertWorkQueue {
            concurrency_limit: Some(1),
            ..UpsertWorkQueue::new(pool.id, "limited")
        })
        .await
        .unwrap();
    let mut deployments = Vec::new();
    for name in ["other", "target"] {
        let dep = backend
            .deployments()
            .upsert_deployment(UpsertDeployment {
                work_pool_id: Some(pool.id),
                concurrency_limit: Some(2),
                ..UpsertDeployment::new(flow.id, name)
            })
            .await
            .unwrap();
        deployments.push(dep.id);
    }
    let now = now_utc();
    let worker = backend
        .workers()
        .register_worker(RegisterWorker::new(pool.id, "serve"), now)
        .await
        .unwrap();
    let target = Some(deployments[1]);
    let mut ids = Vec::new();
    for (i, dep) in [None, Some(deployments[0]), target, target, target, target]
        .into_iter()
        .enumerate()
    {
        let mut cmd = CreateFlowRun::new(
            flow.id,
            format!("shared-{i}"),
            RunState::scheduled(Some(now - Duration::seconds(10 - i as i64))),
        );
        cmd.work_pool_id = Some(pool.id);
        cmd.deployment_id = dep;
        if i == 2 || i == 3 {
            cmd.work_queue_id = Some(queue.id);
        }
        ids.push(backend.flow_runs().create_flow_run(cmd).await.unwrap().id);
    }
    let mut claim = WorkClaim {
        work_pool_id: pool.id,
        deployment_id: target,
        worker_id: Some(worker.id),
        session_id: worker.session_id,
        limit: 10,
        max_active: Some(1),
    };
    let first = backend.flow_runs().claim_work(claim, now).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].id, ids[2]);
    assert_eq!(first[0].worker_id, Some(worker.id));
    assert!(
        backend
            .flow_runs()
            .claim_work(claim, now)
            .await
            .unwrap()
            .is_empty()
    );
    // Existing worker, queue and deployment limits still apply with the filter.
    claim.max_active = Some(5);
    let second = backend.flow_runs().claim_work(claim, now).await.unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].id, ids[4]);
    assert!(
        backend
            .flow_runs()
            .claim_work(claim, now)
            .await
            .unwrap()
            .is_empty()
    );
    // Neither the unbound run nor another deployment was claimed and requeued.
    let rest = backend
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 10, now)
        .await
        .unwrap();
    assert_eq!(rest.iter().map(|run| run.id).collect::<Vec<_>>(), ids[..2]);
    assert!(rest.iter().all(|run| run.version == first[0].version));

    // Delivery backoff must not shift the original schedule or exhaust worker
    // capacity. A different ready run can pass a broken deployment immediately.
    let held = backend
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: rest[1].id,
            expected_version: rest[1].version,
            state: RunState::awaiting_deployment(rest[1].scheduled_start_time),
            reason: None,
        })
        .await
        .unwrap();
    assert_eq!(held.scheduled_start_time, rest[1].scheduled_start_time);
    assert!(held.worker_id.is_none());
    let mut another = CreateFlowRun::new(flow.id, "later", RunState::scheduled(Some(now)));
    another.work_pool_id = Some(pool.id);
    let later = backend.flow_runs().create_flow_run(another).await.unwrap();
    let retry_at = held.updated_at + RunState::DEPLOYMENT_RETRY_DELAY;
    for (when, expected) in [
        (retry_at - Duration::microseconds(1), later.id),
        (retry_at, held.id),
    ] {
        let ready = backend
            .flow_runs()
            .claim_pending_flow_runs(pool.id, 1, when)
            .await
            .unwrap();
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].id, expected);
    }
}

async fn conformance_gpu_heartbeat(backend: Arc<dyn StorageBackend>) {
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("gpu-samples", "process"))
        .await
        .unwrap();
    let now = now_utc();
    let mut reg = RegisterWorker::new(pool.id, "probe");
    reg.metadata = json!({"driver":"process"});
    let workers = backend.workers();
    let worker = workers.register_worker(reg.clone(), now).await.unwrap();
    let devices = [rustflow_core::gpu::GpuDevice {
        uuid: format!("GPU-{}", Uuid::now_v7()),
        name: "GPU".into(),
        total_bytes: 20,
        free_bytes: 10,
        utilization_pct: Some(0),
        temperature_c: None,
        power_mw: None,
    }];
    let sample = Some(devices.as_slice());
    assert!(
        workers
            .heartbeat_with_inventory(worker.id, None, "online", now, sample)
            .await
            .is_err()
    );
    let updated = workers
        .heartbeat_with_inventory(worker.id, worker.session_id, "online", now, sample)
        .await
        .unwrap();
    assert_eq!(updated.metadata["driver"], "process");
    assert_eq!(updated.metadata["gpu_inventory"]["devices"], json!(devices));
    let cleared = workers
        .heartbeat_with_inventory(worker.id, worker.session_id, "online", now, Some(&[]))
        .await
        .unwrap();
    assert_eq!(cleared.metadata["gpu_inventory"]["devices"], json!([]));
    workers.register_worker(reg, now).await.unwrap();
    assert!(
        workers
            .heartbeat_with_inventory(worker.id, worker.session_id, "online", now, sample)
            .await
            .is_err()
    );
}

async fn conformance_worker_capacity_across_streams(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("core", "stream-capacity"))
        .await
        .unwrap();
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("stream-capacity", "process"))
        .await
        .unwrap();
    let now = now_utc();
    let worker = backend
        .workers()
        .register_worker(RegisterWorker::new(pool.id, "reconnecting"), now)
        .await
        .unwrap();
    for i in 0..10 {
        let mut cmd = CreateFlowRun::new(
            flow.id,
            format!("stream-{i}"),
            RunState::scheduled(Some(now)),
        );
        cmd.work_pool_id = Some(pool.id);
        backend.flow_runs().create_flow_run(cmd).await.unwrap();
    }
    assert!(
        !backend
            .pool_has_due_work(pool.id, now - Duration::seconds(1))
            .await
            .unwrap()
    );
    assert!(backend.pool_has_due_work(pool.id, now).await.unwrap());
    assert!(
        !backend
            .pool_has_due_work(rustflow_core::WorkPoolId::new(), now)
            .await
            .unwrap()
    );
    // Reconnecting streams may overlap on different servers for the same worker.
    let mut streams = JoinSet::new();
    for _ in 0..8 {
        let backend = backend.clone();
        streams.spawn(async move {
            backend
                .flow_runs()
                .claim_pending_flow_runs_with_capacity(
                    pool.id,
                    Some(worker.id),
                    worker.session_id,
                    1,
                    Some(2),
                    now,
                )
                .await
                .unwrap()
        });
    }
    let mut claimed = Vec::new();
    while let Some(batch) = streams.join_next().await {
        claimed.extend(batch.unwrap());
    }
    assert_eq!(claimed.len(), 2, "streams exceeded worker capacity");
    let first = &claimed[0];
    let session = worker.session_id.unwrap();
    for (worker_id, session_id, version, expected) in [
        (worker.id, session, first.version, true),
        (worker.id, session, first.version + 1, false),
        (worker.id, Uuid::now_v7(), first.version, false),
        (
            rustflow_core::WorkerId::new(),
            session,
            first.version,
            false,
        ),
    ] {
        assert_eq!(
            backend
                .can_start_flow_run(first.id, worker_id, session_id, version)
                .await
                .unwrap(),
            expected
        );
    }
    backend
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: claimed[0].id,
            expected_version: claimed[0].version,
            state: RunState::completed(),
            reason: None,
        })
        .await
        .unwrap();
    let next = backend
        .flow_runs()
        .claim_pending_flow_runs_with_capacity(
            pool.id,
            Some(worker.id),
            worker.session_id,
            8,
            Some(2),
            now,
        )
        .await
        .unwrap();
    assert_eq!(next.len(), 1, "a batch must fit into the remaining slot");
    assert!(
        !backend
            .can_start_flow_run(first.id, worker.id, session, first.version + 1)
            .await
            .unwrap()
    );
    assert_eq!(
        backend
            .flow_runs()
            .count_active_runs_for_worker(worker.id)
            .await
            .unwrap(),
        2
    );
    let pending = &next[0];
    for (status, expected) in [("draining", true), ("offline", false), ("online", true)] {
        backend
            .workers()
            .heartbeat_worker_with_session(worker.id, Some(session), status, now)
            .await
            .unwrap();
        assert_eq!(
            backend
                .can_start_flow_run(pending.id, worker.id, session, pending.version)
                .await
                .unwrap(),
            expected
        );
    }
    // Full capacity must not mask a superseded session on a stale stream.
    backend
        .workers()
        .register_worker(RegisterWorker::new(pool.id, "reconnecting"), now)
        .await
        .unwrap();
    assert!(
        !backend
            .can_start_flow_run(pending.id, worker.id, session, pending.version)
            .await
            .unwrap()
    );
    let stale = backend
        .flow_runs()
        .claim_pending_flow_runs_with_capacity(
            pool.id,
            Some(worker.id),
            worker.session_id,
            1,
            Some(2),
            now,
        )
        .await;
    assert!(matches!(stale, Err(RustflowError::Conflict(_))));
}

async fn conformance_atomic_work_claiming_no_duplicates(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("core", "claim-flow"))
        .await
        .expect("upsert flow");
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("claim-pool", "process"))
        .await
        .expect("upsert pool");

    let now = now_utc();
    let mut ready_ids = HashSet::new();
    let mut future_ids = HashSet::new();

    for i in 0..10 {
        let mut cmd = CreateFlowRun::new(
            flow.id,
            format!("ready-{i}"),
            RunState::scheduled(Some(now - Duration::seconds(10 - i))),
        );
        cmd.work_pool_id = Some(pool.id);
        let run = backend
            .flow_runs()
            .create_flow_run(cmd)
            .await
            .expect("create ready run");
        ready_ids.insert(run.id);
    }

    for i in 0..2 {
        let mut cmd = CreateFlowRun::new(
            flow.id,
            format!("future-{i}"),
            RunState::scheduled(Some(now + Duration::minutes(10))),
        );
        cmd.work_pool_id = Some(pool.id);
        let run = backend
            .flow_runs()
            .create_flow_run(cmd)
            .await
            .expect("create future run");
        future_ids.insert(run.id);
    }

    let mut set = JoinSet::new();
    for _ in 0..8 {
        let backend = backend.clone();
        let pool_id = pool.id;
        set.spawn(async move {
            let mut local_claimed = Vec::new();
            loop {
                let batch = backend
                    .flow_runs()
                    .claim_pending_flow_runs(pool_id, 2, now)
                    .await
                    .expect("claim batch");
                if batch.is_empty() {
                    break;
                }
                local_claimed.extend(batch);
            }
            local_claimed
        });
    }

    let mut seen_ids = HashSet::new();
    while let Some(res) = set.join_next().await {
        for run in res.expect("worker task join") {
            assert!(
                seen_ids.insert(run.id),
                "duplicate claim detected for flow_run {}",
                run.id
            );
            assert_eq!(run.state_type, StateType::Pending);
            assert_eq!(run.version, 2);

            let transitions = backend
                .flow_runs()
                .list_state_transitions(RunKind::Flow, run.id.into_uuid())
                .await
                .expect("transitions");
            assert_eq!(transitions.len(), 2);
            assert_eq!(transitions[1].from_state, Some(StateType::Scheduled));
            assert_eq!(transitions[1].to_state, StateType::Pending);
        }
    }

    assert_eq!(seen_ids, ready_ids, "must claim exactly the 10 ready runs");
    // The database may return UPDATE rows in heap order. A multi-row grant
    // must retain queue selection order and have one audit per granted run.
    let mut expected = Vec::new();
    for i in [3, 9, 2, 4, 1, 7, 6, 8, 5] {
        let mut cmd = CreateFlowRun::new(
            flow.id,
            format!("order-{i}"),
            RunState::scheduled(Some(now - Duration::seconds(i))),
        );
        cmd.work_pool_id = Some(pool.id);
        let run = backend.flow_runs().create_flow_run(cmd).await.unwrap();
        expected.push((i, run.id));
    }
    expected.sort_unstable_by_key(|v| std::cmp::Reverse(v.0));
    let ordered = backend
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 32, now)
        .await
        .unwrap();
    assert_eq!(
        ordered.iter().map(|r| r.id).collect::<Vec<_>>(),
        expected.iter().map(|r| r.1).collect::<Vec<_>>()
    );
    for run in ordered {
        let audit = backend
            .flow_runs()
            .list_state_transitions(RunKind::Flow, run.id.into_uuid())
            .await
            .unwrap();
        assert_eq!(audit.len(), 2);
        assert_eq!(audit[1].to_state, StateType::Pending);
    }
    for future_id in future_ids {
        let run = backend
            .flow_runs()
            .get_flow_run(future_id)
            .await
            .expect("get future run");
        assert_eq!(run.state_type, StateType::Scheduled);
        assert_eq!(run.version, 1);
    }
}

async fn archive_rechecks_payloads_and_preserves_replay_fences(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("archive", "logs"))
        .await
        .unwrap();
    let mut run = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(flow.id, "old", RunState::pending()))
        .await
        .unwrap();
    let logs = backend.logs();
    let entries: Vec<_> = (0..2)
        .map(|i| LogEntry {
            id: Uuid::now_v7(),
            flow_run_id: Some(run.id),
            task_run_id: None,
            level: "info".into(),
            logger_name: "archive".into(),
            message: format!("row-{i}"),
            timestamp: now_utc() - Duration::days(9000),
        })
        .collect();
    logs.insert_logs_batch(&entries).await.unwrap();
    let cutoff = now_utc() + Duration::hours(1);
    assert!(
        !logs
            .archive_candidates(cutoff, 1000)
            .await
            .unwrap()
            .iter()
            .any(|e| e.flow_run_id == Some(run.id))
    );
    for state in [RunState::running(), RunState::completed()] {
        run = backend
            .flow_runs()
            .apply_flow_run_state(ApplyFlowRunState {
                flow_run_id: run.id,
                expected_version: run.version,
                state,
                reason: None,
            })
            .await
            .unwrap();
    }
    let page = logs
        .archive_candidates(cutoff, 1000)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.flow_run_id == Some(run.id))
        .collect::<Vec<_>>();
    assert_eq!(page.len(), 2);
    let mut stale = page.clone();
    stale[1].message.push('!');
    assert!(logs.prune_archived(cutoff, &stale).await.is_err());
    let list = || logs.list_logs_by_flow_run(run.id, Pagination::new(10, 0));
    assert_eq!(list().await.unwrap(), page);
    logs.prune_archived(cutoff, &page).await.unwrap();
    assert_eq!(logs.insert_logs_batch(&entries).await.unwrap(), 0);
    assert!(list().await.unwrap().is_empty());
    assert!(
        logs.query_logs(
            &rustflow_core::LogFilter {
                flow_run_id: Some(run.id),
                ..Default::default()
            },
            Pagination::new(10, 0)
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        backend
            .flow_runs()
            .get_flow_run(run.id)
            .await
            .unwrap()
            .state_type,
        StateType::Completed
    );
}

async fn conformance_logs_batch_and_task_cache_lookup(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("core", "logs-cache-flow"))
        .await
        .expect("upsert flow");
    let flow_run = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(
            flow.id,
            "logs-cache-run",
            RunState::running().with_data_ref("s3://flows/input.json"),
        ))
        .await
        .expect("create flow run");
    assert_eq!(
        flow_run.state_data_ref.as_deref(),
        Some("s3://flows/input.json")
    );

    let cache_key = format!("cache-key-{}", Uuid::now_v7());

    // A non-completed task with the same cache key must be ignored.
    let mut pending_cmd = CreateTaskRun::new(
        flow_run.id,
        "compute",
        "compute-pending",
        RunState::pending(),
    );
    pending_cmd.cache_key = Some(cache_key.clone());
    let _pending_task = backend
        .task_runs()
        .create_task_run(pending_cmd)
        .await
        .expect("create pending cached task");
    assert!(
        backend
            .task_runs()
            .find_completed_task_by_cache_key(&cache_key)
            .await
            .expect("lookup cache")
            .is_none()
    );

    // Completed task with state_data_ref becomes discoverable via cache lookup.
    let mut done_cmd = CreateTaskRun::new(
        flow_run.id,
        "compute",
        "compute-done",
        RunState::completed().with_data_ref("s3://cache/result-v1.bin"),
    );
    done_cmd.cache_key = Some(cache_key.clone());
    let done_task = backend
        .task_runs()
        .create_task_run(done_cmd)
        .await
        .expect("create completed cached task");

    let hit = backend
        .task_runs()
        .find_completed_task_by_cache_key(&cache_key)
        .await
        .expect("cache lookup")
        .expect("cache hit expected");
    assert_eq!(hit.id, done_task.id);
    assert_eq!(
        hit.state_data_ref.as_deref(),
        Some("s3://cache/result-v1.bin")
    );

    // Batch log insertion, chronological ordering, and pagination.
    let base_ts = now_utc();
    let entries = vec![
        LogEntry {
            id: Uuid::now_v7(),
            flow_run_id: Some(flow_run.id),
            task_run_id: Some(done_task.id),
            level: "INFO".to_string(),
            message: "second".to_string(),
            logger_name: "task".to_string(),
            timestamp: base_ts + Duration::milliseconds(10),
        },
        LogEntry {
            id: Uuid::now_v7(),
            flow_run_id: Some(flow_run.id),
            task_run_id: None,
            level: "INFO".to_string(),
            message: "first".to_string(),
            logger_name: "flow".to_string(),
            timestamp: base_ts,
        },
        LogEntry {
            id: Uuid::now_v7(),
            flow_run_id: Some(flow_run.id),
            task_run_id: Some(done_task.id),
            level: "WARN".to_string(),
            message: "third".to_string(),
            logger_name: "task".to_string(),
            timestamp: base_ts + Duration::milliseconds(20),
        },
    ];

    let inserted = backend
        .logs()
        .insert_logs_batch(&entries)
        .await
        .expect("insert log batch");
    assert_eq!(inserted, 3);

    let all_logs = backend
        .logs()
        .list_logs_by_flow_run(flow_run.id, Pagination::new(10, 0))
        .await
        .expect("list logs");
    let messages: Vec<&str> = all_logs.iter().map(|l| l.message.as_str()).collect();
    assert_eq!(messages, vec!["first", "second", "third"]);

    let page = backend
        .logs()
        .list_logs_by_flow_run(flow_run.id, Pagination::new(1, 1))
        .await
        .expect("list logs page");
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].message, "second");

    let logs = backend.logs();
    assert_eq!(logs.insert_logs_batch(&entries).await.unwrap(), 0);
    let mut duplicate = entries[0].clone();
    duplicate.message = "do not replace the original".into();
    let new_entry = LogEntry {
        id: Uuid::now_v7(),
        message: "after reconnect".into(),
        timestamp: base_ts + Duration::milliseconds(30),
        ..entries[0].clone()
    };
    let inserted = logs
        .insert_logs_returning_ids(&[duplicate, new_entry.clone(), new_entry.clone()])
        .await
        .unwrap();
    assert_eq!(inserted, HashSet::from([new_entry.id]));
    let rows = logs
        .list_logs_by_flow_run(flow_run.id, Pagination::new(10, 0))
        .await
        .unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[1].message, "second");
    assert_eq!(rows[3].message, "after reconnect");

    // A bad last row must roll back all prior chunks, even when the caller
    // supplied a mix of nullable IDs and repeated entries.
    let mut bulk: Vec<_> = (0..257)
        .map(|i| LogEntry {
            id: Uuid::now_v7(),
            task_run_id: (i % 2 == 0).then_some(done_task.id),
            message: format!("'quoted', 雪 🚀 {i}"),
            timestamp: base_ts + Duration::milliseconds(100 + i),
            ..entries[0].clone()
        })
        .collect();
    bulk.push(LogEntry {
        id: Uuid::now_v7(),
        flow_run_id: Some(FlowRunId::new()),
        ..bulk[0].clone()
    });
    assert!(logs.insert_logs_batch(&bulk).await.is_err());
    bulk.pop();
    bulk.push(LogEntry {
        message: "later duplicate".into(),
        ..bulk[0].clone()
    });
    let ids = logs.insert_logs_returning_ids(&bulk).await.unwrap();
    assert_eq!(ids, bulk.iter().map(|entry| entry.id).collect());
    let rows = logs
        .list_logs_by_flow_run(flow_run.id, Pagination::new(3, 4))
        .await
        .unwrap();
    assert_eq!(rows[0].message, bulk[0].message);
    assert_eq!(rows[0].task_run_id, Some(done_task.id));
    assert_eq!(rows[1].task_run_id, None);
    assert_eq!(rows[2].message, bulk[2].message);
}

async fn conformance_deployments_and_workers_lifecycle(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("m2", "deploy-flow"))
        .await
        .expect("upsert flow");
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("m2-pool", "process"))
        .await
        .expect("upsert pool");

    let cron_schedule = Schedule::Cron {
        expression: "0 * * * *".to_string(),
        timezone: "UTC".to_string(),
    };
    let dep1 = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "hourly".to_string(),
            schedule: Some(cron_schedule.clone()),
            parameters: json!({ "mode": "full" }),
            parameter_schema: json!({
                "type": "object",
                "properties": { "mode": { "type": "string", "default": "full" } }
            }),
            entrypoint: Some("flows/etl.py:hourly_etl".to_string()),
            working_dir: Some("/srv/pipelines".to_string()),
            pull_steps: vec![
                rustflow_core::PullStep::GitClone {
                    repository: "https://example.com/org/repo.git".to_string(),
                    branch: Some("main".to_string()),
                    commit: None,
                    directory: None,
                    credentials_block: Some("git-token".to_string()),
                },
                rustflow_core::PullStep::SetWorkingDirectory {
                    directory: "flows".to_string(),
                },
                rustflow_core::PullStep::HttpArchive {
                    url: "https://example.org/src.zip".into(),
                    directory: None,
                    credentials_block: None,
                    max_bytes: Some(4096),
                    max_files: Some(12),
                },
                rustflow_core::PullStep::S3Pull {
                    bucket: Some("assets".into()),
                    prefix: "config".into(),
                    directory: None,
                    s3_bucket_block: None,
                    credentials_block: None,
                    max_bytes: Some(512),
                    max_files: Some(3),
                },
            ],
            paused: false,
            ..UpsertDeployment::new(flow.id, "hourly")
        })
        .await
        .expect("insert deployment");
    assert_eq!(dep1.version, 1);
    assert_eq!(dep1.schedule, Some(cron_schedule));
    assert_eq!(dep1.entrypoint.as_deref(), Some("flows/etl.py:hourly_etl"));
    assert_eq!(dep1.working_dir.as_deref(), Some("/srv/pipelines"));
    assert_eq!(dep1.pull_steps.len(), 4);
    let stored = backend.deployments().get_deployment(dep1.id).await.unwrap();
    let steps = serde_json::to_value(&stored.pull_steps).unwrap();
    assert_eq!(steps[2]["max_bytes"], 4096);
    assert_eq!(steps[2]["max_files"], 12);
    assert_eq!(steps[3]["max_bytes"], 512);
    assert_eq!(steps[3]["max_files"], 3);
    assert_eq!(
        dep1.parameter_schema["properties"]["mode"]["type"],
        "string"
    );

    // Upserting the same (flow_id, name) updates in place and bumps version.
    let interval_schedule = Schedule::Interval {
        seconds: 300,
        anchor_time: None,
    };
    // Automatic runs cannot supply missing defaults. A rejected update must
    // leave the last valid deployment and version in place.
    let invalid = UpsertDeployment {
        schedules: vec![interval_schedule.clone()],
        parameter_schema: json!({"required": ["mode"]}),
        ..UpsertDeployment::new(flow.id, "hourly")
    };
    let error = backend
        .deployments()
        .upsert_deployment(invalid)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("mode"), "{error}");
    let preserved = backend.deployments().get_deployment(dep1.id).await.unwrap();
    assert_eq!(preserved.version, dep1.version);
    assert_eq!(preserved.parameters, dep1.parameters);

    for invalid in [
        Schedule::Interval {
            seconds: 0,
            anchor_time: None,
        },
        Schedule::Cron {
            expression: "0 * * * *".into(),
            timezone: "No/Such".into(),
        },
        Schedule::RRule {
            rrule: "FREQ=MINUTELY;INTERVAL=0".into(),
            timezone: "UTC".into(),
        },
    ] {
        let result = backend
            .deployments()
            .upsert_deployment(UpsertDeployment {
                schedules: vec![interval_schedule.clone(), invalid],
                ..UpsertDeployment::new(flow.id, "hourly")
            })
            .await;
        assert!(
            matches!(result, Err(RustflowError::InvalidInput(msg)) if msg.contains("schedules[1]"))
        );
        assert_eq!(
            backend.deployments().get_deployment(dep1.id).await.unwrap(),
            dep1
        );
    }

    let dep1_updated = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "hourly".to_string(),
            schedule: Some(interval_schedule.clone()),
            parameters: json!({ "mode": "delta" }),
            parameter_schema: json!({}),
            entrypoint: Some("pkg.etl:hourly_etl".to_string()),
            working_dir: None,
            pull_steps: Vec::new(),
            paused: false,
            ..UpsertDeployment::new(flow.id, "hourly")
        })
        .await
        .expect("update deployment");
    assert_eq!(dep1_updated.id, dep1.id);
    assert_eq!(dep1_updated.version, 2);
    assert_eq!(dep1_updated.schedule, Some(interval_schedule));
    assert_eq!(dep1_updated.parameter_schema, json!({}));
    assert_eq!(
        dep1_updated.entrypoint.as_deref(),
        Some("pkg.etl:hourly_etl")
    );
    assert_eq!(dep1_updated.working_dir, None);
    assert!(dep1_updated.pull_steps.is_empty());

    // Paused and unscheduled deployments must be excluded from active scheduled lookup.
    let paused_dep = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "paused-one".to_string(),
            schedule: Some(Schedule::Interval {
                seconds: 60,
                anchor_time: None,
            }),
            parameters: json!({}),
            parameter_schema: json!({}),
            paused: true,
            ..UpsertDeployment::new(flow.id, "paused-one")
        })
        .await
        .expect("insert paused deployment");
    let unscheduled_dep = backend
        .deployments()
        .upsert_deployment(UpsertDeployment::new(flow.id, "manual-only"))
        .await
        .expect("insert unscheduled deployment");

    let active = backend
        .deployments()
        .list_active_scheduled_deployments()
        .await
        .expect("list active scheduled");
    let active_ids: HashSet<_> = active.iter().map(|d| d.id).collect();
    assert!(active_ids.contains(&dep1.id));
    assert!(!active_ids.contains(&paused_dep.id));
    assert!(!active_ids.contains(&unscheduled_dep.id));

    let repo = backend.deployments();
    let before = repo.scheduler_revision().await.unwrap().unwrap();
    assert!(
        repo.scheduler_candidates(before, &[])
            .await
            .unwrap()
            .is_empty()
    );
    let requested = repo
        .scheduler_candidates(
            before,
            &[dep1.id, dep1.id, paused_dep.id, unscheduled_dep.id],
        )
        .await
        .unwrap();
    assert_eq!(requested.len(), 1);
    assert_eq!(requested[0].id, dep1.id);
    let edited = repo
        .upsert_deployment(UpsertDeployment {
            schedule: Some(Schedule::Interval {
                seconds: 120,
                anchor_time: None,
            }),
            ..UpsertDeployment::new(flow.id, "delta")
        })
        .await
        .unwrap();
    let after = repo.scheduler_revision().await.unwrap().unwrap();
    assert!(after > before);
    let changed = repo.scheduler_candidates(before, &[]).await.unwrap();
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].id, edited.id);
    assert!(repo.delete_deployment(edited.id).await.unwrap());
    assert!(
        repo.scheduler_candidates(before, &[edited.id])
            .await
            .unwrap()
            .is_empty()
    );

    // Worker registration, heartbeat, and stale offline marking.
    let t0 = now_utc();
    let w_stale = backend
        .workers()
        .register_worker(RegisterWorker::new(pool.id, "worker-stale"), t0)
        .await
        .expect("register stale worker");
    let w_fresh = backend
        .workers()
        .register_worker(RegisterWorker::new(pool.id, "worker-fresh"), t0)
        .await
        .expect("register fresh worker");

    let w_fresh_hb = backend
        .workers()
        .heartbeat_worker(w_fresh.id, "online", t0 + Duration::seconds(40))
        .await
        .expect("heartbeat fresh worker");
    assert_eq!(w_fresh_hb.last_heartbeat_at, t0 + Duration::seconds(40));

    let marked = backend
        .workers()
        .mark_stale_workers_offline(t0 + Duration::seconds(20))
        .await
        .expect("mark stale offline");
    assert_eq!(marked, 1);

    let workers = backend
        .workers()
        .list_workers_by_pool(pool.id)
        .await
        .expect("list pool workers");
    let stale_after = workers
        .iter()
        .find(|w| w.id == w_stale.id)
        .expect("stale exists");
    let fresh_after = workers
        .iter()
        .find(|w| w.id == w_fresh.id)
        .expect("fresh exists");
    assert_eq!(stale_after.status, "offline");
    assert_eq!(fresh_after.status, "online");
}

async fn conformance_events_and_automations_buckets(backend: Arc<dyn StorageBackend>) {
    let t0 = now_utc();
    let e1 = Event {
        id: EventId::new(),
        name: "rustflow.flow_run.failed".to_string(),
        resource_id: "run-a".to_string(),
        resource_kind: "flow_run".to_string(),
        payload: json!({ "attempt": 1 }),
        occurred_at: t0,
        received_at: t0,
    };
    let e2 = Event {
        id: EventId::new(),
        name: "rustflow.flow_run.completed".to_string(),
        resource_id: "run-b".to_string(),
        resource_kind: "flow_run".to_string(),
        payload: json!({ "attempt": 1 }),
        occurred_at: t0 + Duration::milliseconds(50),
        received_at: t0 + Duration::milliseconds(50),
    };
    // Contains underscore to verify LIKE metacharacter escaping matches literally.
    let e3 = Event {
        id: EventId::new(),
        name: "rustflow.flowXrun.failed".to_string(),
        resource_id: "run-c".to_string(),
        resource_kind: "flow_run".to_string(),
        payload: json!({}),
        occurred_at: t0 + Duration::milliseconds(100),
        received_at: t0 + Duration::milliseconds(100),
    };

    assert_eq!(backend.events().insert_events_batch(&[]).await.unwrap(), 0);
    let inserted = backend
        .events()
        .insert_events_batch(&[e1.clone(), e2.clone(), e3.clone()])
        .await
        .expect("insert events batch");
    assert_eq!(inserted, 3);

    let failed_events = backend
        .events()
        .list_events(
            &EventFilter {
                name_prefix: Some("rustflow.flow_run.".to_string()),
                resource_kind: Some("flow_run".to_string()),
                occurred_after: Some(t0),
                occurred_before: Some(t0 + Duration::milliseconds(100)),
                ..EventFilter::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("filter events");
    let names: Vec<&str> = failed_events.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["rustflow.flow_run.completed", "rustflow.flow_run.failed"]
    );

    let by_resource = backend
        .events()
        .list_events(
            &EventFilter {
                resource_id: Some("run-c".to_string()),
                ..EventFilter::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("filter by resource_id");
    assert_eq!(by_resource.len(), 1);
    assert_eq!(by_resource[0].id, e3.id);

    // Automation upsert, lookup, enable/disable toggle.
    let trigger = TriggerSpec::Proactive {
        after_event_prefix: "rustflow.flow_run.running".to_string(),
        expect_event_prefix: "rustflow.flow_run.completed".to_string(),
        resource_kind: Some("flow_run".to_string()),
        within_ms: 5_000,
    };
    let actions = vec![ActionSpec::LogAlert {
        level: "warn".to_string(),
        message: "sla breach".to_string(),
    }];

    let auto1 = backend
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "sla-watch".to_string(),
            enabled: true,
            trigger: trigger.clone(),
            actions: actions.clone(),
        })
        .await
        .expect("insert automation");
    assert!(auto1.enabled);

    let fetched = backend
        .automations()
        .get_automation(auto1.id)
        .await
        .expect("get automation");
    assert_eq!(fetched.name, "sla-watch");

    let missing = backend
        .automations()
        .get_automation(AutomationId::new())
        .await;
    assert!(matches!(missing, Err(RustflowError::NotFound { .. })));

    let enabled = backend
        .automations()
        .list_enabled_automations()
        .await
        .expect("list enabled");
    assert!(enabled.iter().any(|a| a.id == auto1.id));

    let auto1_disabled = backend
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "sla-watch".to_string(),
            enabled: false,
            trigger,
            actions,
        })
        .await
        .expect("disable automation");
    assert_eq!(auto1_disabled.id, auto1.id);
    assert!(!auto1_disabled.enabled);

    let enabled_after = backend
        .automations()
        .list_enabled_automations()
        .await
        .expect("list enabled after disable");
    assert!(!enabled_after.iter().any(|a| a.id == auto1.id));

    // Bucket upsert, pending prefix scan, atomic mark_bucket_triggered, delete.
    let bucket_proactive = AutomationBucket {
        automation_id: auto1.id,
        bucket_key: "proactive:run-1".to_string(),
        count: 1,
        window_start: t0,
        window_end: t0 + Duration::seconds(5),
        triggered_at: None,
    };
    let bucket_reactive = AutomationBucket {
        automation_id: auto1.id,
        bucket_key: "reactive:global".to_string(),
        count: 2,
        window_start: t0,
        window_end: t0 + Duration::seconds(10),
        triggered_at: None,
    };
    backend
        .automations()
        .upsert_bucket(&bucket_proactive)
        .await
        .expect("upsert proactive bucket");
    backend
        .automations()
        .upsert_bucket(&bucket_reactive)
        .await
        .expect("upsert reactive bucket");

    let pending = backend
        .automations()
        .list_pending_buckets("proactive:")
        .await
        .expect("list pending proactive buckets");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].bucket_key, "proactive:run-1");

    assert!(
        backend
            .automations()
            .mark_bucket_triggered(auto1.id, "proactive:run-1", t0 + Duration::seconds(6))
            .await
            .expect("first trigger mark wins")
    );
    assert!(
        !backend
            .automations()
            .mark_bucket_triggered(auto1.id, "proactive:run-1", t0 + Duration::seconds(7))
            .await
            .expect("second trigger mark is no-op")
    );

    let pending_after_mark = backend
        .automations()
        .list_pending_buckets("proactive:")
        .await
        .expect("pending after trigger");
    assert!(pending_after_mark.is_empty());

    let loaded = backend
        .automations()
        .get_bucket(auto1.id, "proactive:run-1")
        .await
        .expect("get triggered bucket")
        .expect("bucket exists");
    assert!(loaded.triggered_at.is_some());

    assert!(
        backend
            .automations()
            .delete_bucket(auto1.id, "proactive:run-1")
            .await
            .expect("delete existing bucket")
    );
    assert!(
        !backend
            .automations()
            .delete_bucket(auto1.id, "proactive:run-1")
            .await
            .expect("delete missing bucket")
    );
}

async fn conformance_variables_and_atomic_reactive_bucket(backend: Arc<dyn StorageBackend>) {
    // 1. VariableRepo CRUD
    assert!(
        backend
            .variables()
            .get_variable("missing_key")
            .await
            .expect("get missing")
            .is_none()
    );
    assert!(
        !backend
            .variables()
            .delete_variable("missing_key")
            .await
            .expect("delete missing")
    );

    let v1 = backend
        .variables()
        .upsert_variable(UpsertVariable {
            key: "env_mode".to_string(),
            value: json!("staging"),
            is_secret: false,
            description: Some("target env".to_string()),
        })
        .await
        .expect("upsert var1");
    assert_eq!(v1.value, json!("staging"));
    assert!(!v1.is_secret);

    backend
        .variables()
        .upsert_variable(UpsertVariable {
            key: "api_token".to_string(),
            value: json!("cipher-blob"),
            is_secret: true,
            description: None,
        })
        .await
        .expect("upsert var2");

    let v1_upd = backend
        .variables()
        .upsert_variable(UpsertVariable {
            key: "env_mode".to_string(),
            value: json!({ "tier": "prod" }),
            is_secret: false,
            description: Some("updated".to_string()),
        })
        .await
        .expect("update var1");
    assert_eq!(v1_upd.value, json!({ "tier": "prod" }));

    let listed = backend
        .variables()
        .list_variables(Pagination::new(50, 0))
        .await
        .expect("list vars");
    let keys: Vec<&str> = listed.iter().map(|v| v.key.as_str()).collect();
    assert_eq!(keys, vec!["api_token", "env_mode"]);

    assert!(
        backend
            .variables()
            .delete_variable("env_mode")
            .await
            .expect("delete existing")
    );
    assert!(
        backend
            .variables()
            .get_variable("env_mode")
            .await
            .expect("get deleted")
            .is_none()
    );

    // 2. Concurrent atomic reactive bucket increment & window/trigger reset
    let auto = backend
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "atomic-bucket-test".to_string(),
            enabled: true,
            trigger: TriggerSpec::Reactive {
                event_name_prefix: "rustflow.atomic".to_string(),
                resource_kind: None,
                resource_id: None,
                threshold: 25,
                within_ms: 60_000,
                group_by_resource: false,
            },
            actions: vec![],
        })
        .await
        .expect("upsert auto");

    let base_now = now_utc();
    let base_end = base_now + Duration::seconds(60);
    let mut set = JoinSet::new();
    for _ in 0..20 {
        let b = backend.clone();
        let auto_id = auto.id;
        set.spawn(async move {
            b.automations()
                .increment_or_reset_reactive_bucket(auto_id, "reactive:global", base_now, base_end)
                .await
                .expect("atomic inc")
        });
    }
    let mut max_count = 0i64;
    while let Some(res) = set.join_next().await {
        max_count = max_count.max(res.expect("join").count);
    }
    assert_eq!(
        max_count, 20,
        "concurrent atomic increments must not lose updates"
    );

    let fetched = backend
        .automations()
        .get_bucket(auto.id, "reactive:global")
        .await
        .expect("get bucket")
        .expect("bucket exists");
    assert_eq!(fetched.count, 20);

    // Mark triggered -> next increment must reset to 1 and clear triggered_at.
    assert!(
        backend
            .automations()
            .mark_bucket_triggered(auto.id, "reactive:global", base_now + Duration::seconds(1))
            .await
            .expect("mark triggered")
    );
    let after_trigger = backend
        .automations()
        .increment_or_reset_reactive_bucket(
            auto.id,
            "reactive:global",
            base_now + Duration::seconds(2),
            base_end,
        )
        .await
        .expect("reset after trigger");
    assert_eq!(after_trigger.count, 1);
    assert!(after_trigger.triggered_at.is_none());

    // Advance beyond window_end -> must reset to 1 with new window.
    let expired_now = base_end + Duration::seconds(5);
    let after_expiry = backend
        .automations()
        .increment_or_reset_reactive_bucket(
            auto.id,
            "reactive:global",
            expired_now,
            expired_now + Duration::seconds(60),
        )
        .await
        .expect("reset after expiry");
    assert_eq!(after_expiry.count, 1);
}

async fn conformance_work_queues_decay_and_deployment_limits(backend: Arc<dyn StorageBackend>) {
    // 1. Work Queue priority ordering, paused queue skipping, and queue concurrency limits.
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("m6", "queue-flow"))
        .await
        .expect("flow");
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("m6-pool", "process"))
        .await
        .expect("pool");

    let q_high = backend
        .work_queues()
        .upsert_work_queue(UpsertWorkQueue {
            work_pool_id: pool.id,
            name: "high".to_string(),
            priority: 1,
            concurrency_limit: Some(1),
            paused: false,
            description: Some("high priority capped".to_string()),
        })
        .await
        .expect("q_high");
    let q_low = backend
        .work_queues()
        .upsert_work_queue(UpsertWorkQueue {
            work_pool_id: pool.id,
            name: "low".to_string(),
            priority: 5,
            concurrency_limit: None,
            paused: false,
            description: None,
        })
        .await
        .expect("q_low");
    let q_paused = backend
        .work_queues()
        .upsert_work_queue(UpsertWorkQueue {
            work_pool_id: pool.id,
            name: "paused".to_string(),
            priority: 1,
            concurrency_limit: None,
            paused: true,
            description: None,
        })
        .await
        .expect("q_paused");

    let listed = backend
        .work_queues()
        .list_work_queues_by_pool(pool.id)
        .await
        .expect("list queues");
    assert_eq!(listed.len(), 3);
    assert_eq!(listed[0].priority, 1);

    let t0 = now_utc();
    let mk_run = |name: &str, queue_id: Option<_>, dep_id: Option<_>| CreateFlowRun {
        flow_id: flow.id,
        deployment_id: dep_id,
        work_pool_id: Some(pool.id),
        work_queue_id: queue_id,
        parent_task_run_id: None,
        root_flow_run_id: None,
        name: name.to_string(),
        initial_state: RunState::scheduled(Some(t0 - Duration::seconds(5))),
        parameters: json!({}),
        idempotency_key: None,
        skip_late_expiration: false,
    };

    let r_unqueued = backend
        .flow_runs()
        .create_flow_run(mk_run("unqueued", None, None))
        .await
        .expect("unqueued");
    let r_paused = backend
        .flow_runs()
        .create_flow_run(mk_run("paused-run", Some(q_paused.id), None))
        .await
        .expect("paused");
    let r_low = backend
        .flow_runs()
        .create_flow_run(mk_run("low-run", Some(q_low.id), None))
        .await
        .expect("low");
    let r_high1 = backend
        .flow_runs()
        .create_flow_run(mk_run("high-1", Some(q_high.id), None))
        .await
        .expect("high1");
    let r_high2 = backend
        .flow_runs()
        .create_flow_run(mk_run("high-2", Some(q_high.id), None))
        .await
        .expect("high2");

    // Claiming 3 runs must pick: high-1 (prio 1), low-run (prio 5; high-2 blocked by cap=1), unqueued (prio 1000).
    // Paused queue run must NOT be claimed.
    let claimed = backend
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 3, t0)
        .await
        .expect("claim 3");
    let claimed_ids: Vec<_> = claimed.iter().map(|r| r.id).collect();
    assert_eq!(
        claimed_ids,
        vec![r_high1.id, r_low.id, r_unqueued.id],
        "expected priority order with queue cap skipping and paused skip"
    );

    // Filter by work_queue_id.
    let high_runs = backend
        .flow_runs()
        .list_flow_runs(
            &FlowRunFilter {
                work_queue_id: Some(q_high.id),
                ..Default::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("filter by queue");
    assert_eq!(high_runs.len(), 2);

    // Completing high-1 frees the queue slot so high-2 can be claimed.
    backend
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: r_high1.id,
            expected_version: claimed[0].version,
            state: RunState::completed().with_message("done"),
            reason: None,
        })
        .await
        .expect("complete high-1");
    let claimed2 = backend
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 2, t0)
        .await
        .expect("claim remaining");
    assert_eq!(claimed2.len(), 1);
    assert_eq!(claimed2[0].id, r_high2.id);

    // Verify paused run is still scheduled.
    assert_eq!(
        backend
            .flow_runs()
            .get_flow_run(r_paused.id)
            .await
            .expect("get paused")
            .state_type,
        StateType::Scheduled
    );

    // 2. Multi-schedule deployment, deployment concurrency limit, active lookup, delete.
    let multi_dep = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            name: "multi-capped".to_string(),
            schedule: None,
            schedules: vec![
                Schedule::Interval {
                    seconds: 300,
                    anchor_time: None,
                },
                Schedule::Cron {
                    expression: "0 * * * *".to_string(),
                    timezone: "UTC".to_string(),
                },
            ],
            parameters: json!({}),
            parameter_schema: json!({}),
            concurrency_limit: Some(1),
            collision_strategy: rustflow_core::CollisionStrategy::CancelNew,
            entrypoint: None,
            working_dir: None,
            pull_steps: Vec::new(),
            paused: false,
            ..UpsertDeployment::new(flow.id, "multi-capped")
        })
        .await
        .expect("multi dep");
    assert_eq!(multi_dep.schedules.len(), 2);
    assert!(multi_dep.schedule.is_some());
    assert_eq!(multi_dep.concurrency_limit, Some(1));
    assert_eq!(
        multi_dep.collision_strategy,
        rustflow_core::CollisionStrategy::CancelNew
    );

    let d1 = backend
        .flow_runs()
        .create_flow_run(mk_run("dep-1", None, Some(multi_dep.id)))
        .await
        .expect("d1");
    let d2 = backend
        .flow_runs()
        .create_flow_run(mk_run("dep-2", None, Some(multi_dep.id)))
        .await
        .expect("d2");
    let dep_claim = backend
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 5, t0)
        .await
        .expect("dep claim");
    assert_eq!(dep_claim.len(), 1);
    assert_eq!(dep_claim[0].id, d1.id);
    let active_dep = backend
        .flow_runs()
        .list_active_runs_by_deployment(multi_dep.id)
        .await
        .expect("active dep runs");
    assert_eq!(active_dep.len(), 1);
    assert_eq!(active_dep[0].id, d1.id);

    // Filter by deployment_id.
    let by_dep = backend
        .flow_runs()
        .list_flow_runs(
            &FlowRunFilter {
                deployment_id: Some(multi_dep.id),
                ..Default::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("filter by dep");
    assert_eq!(by_dep.len(), 2);

    backend
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: d1.id,
            expected_version: dep_claim[0].version,
            state: RunState::completed().with_message("done"),
            reason: None,
        })
        .await
        .expect("complete d1");
    let dep_claim2 = backend
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 5, t0)
        .await
        .expect("dep claim 2");
    assert_eq!(dep_claim2.len(), 1);
    assert_eq!(dep_claim2[0].id, d2.id);

    assert!(
        backend
            .deployments()
            .delete_deployment(multi_dep.id)
            .await
            .expect("delete deployment")
    );
    assert!(
        !backend
            .deployments()
            .delete_deployment(multi_dep.id)
            .await
            .expect("delete missing deployment")
    );
    assert!(
        backend
            .work_queues()
            .delete_work_queue(q_paused.id)
            .await
            .expect("delete queue")
    );

    // 3. Rate-limit decay (token bucket) via slot_decay_per_second.
    let mut decay_cmd = UpsertConcurrencyLimit::new("rate-limit-m6", 2);
    decay_cmd.slot_decay_per_second = 1.0;
    backend
        .leases()
        .upsert_concurrency_limit(decay_cmd)
        .await
        .expect("upsert decay limit");

    let base = now_utc();
    let req = |holder: &str| AcquireLeaseRequest {
        tag: "rate-limit-m6".to_string(),
        holder_id: holder.to_string(),
        slots: 1,
        ttl_ms: 10_000,
    };

    let l1 = match backend
        .leases()
        .acquire_lease(req("h1"), base)
        .await
        .expect("acq 1")
    {
        AcquireLeaseOutcome::Acquired(l) => l,
        other => panic!("expected acquired, got {other:?}"),
    };
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(req("h2"), base)
            .await
            .expect("acq 2"),
        AcquireLeaseOutcome::Acquired(_)
    ));
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(req("h3"), base)
            .await
            .expect("acq 3 exhausted"),
        AcquireLeaseOutcome::Exhausted { max_slots: 2, .. }
    ));

    // Releasing early MUST NOT bypass time-based decay.
    assert!(backend.leases().release_lease(l1.id).await.expect("rel l1"));
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(req("h3"), base)
            .await
            .expect("still exhausted after release"),
        AcquireLeaseOutcome::Exhausted { .. }
    ));

    // 0.5s later only 0.5 slots decayed -> 1.5 + 1.0 > 2.0 -> still exhausted.
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(req("h3"), base + Duration::milliseconds(500))
            .await
            .expect("still exhausted at 0.5s"),
        AcquireLeaseOutcome::Exhausted { .. }
    ));

    // 1.0s later 1.0 slot decayed -> 1.0 + 1.0 <= 2.0 -> succeeds.
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(req("h3"), base + Duration::seconds(1))
            .await
            .expect("acquired after 1s decay"),
        AcquireLeaseOutcome::Acquired(_)
    ));

    // Long idle period clamps effective occupied slots to 0 (no excess burst > max_slots).
    let far_future = base + Duration::seconds(100);
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(req("h4"), far_future)
            .await
            .expect("burst 1"),
        AcquireLeaseOutcome::Acquired(_)
    ));
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(req("h5"), far_future)
            .await
            .expect("burst 2"),
        AcquireLeaseOutcome::Acquired(_)
    ));
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(req("h6"), far_future)
            .await
            .expect("burst 3 capped"),
        AcquireLeaseOutcome::Exhausted { .. }
    ));
}

async fn conformance_audit_lease_fixes(backend: Arc<dyn StorageBackend>) {
    // 1. Disabling decay reconciles active_slots from live leases (no deadlock),
    //    and reaping expired leases on decaying limits reports released_slots == 0.
    let mut decay_cmd = UpsertConcurrencyLimit::new("decay-toggle-audit", 2);
    decay_cmd.slot_decay_per_second = 1.0;
    backend
        .leases()
        .upsert_concurrency_limit(decay_cmd)
        .await
        .expect("upsert decay toggle limit");

    let t0 = now_utc() - Duration::seconds(20);
    for holder in ["h1", "h2"] {
        assert!(matches!(
            backend
                .leases()
                .acquire_lease(
                    AcquireLeaseRequest {
                        tag: "decay-toggle-audit".to_string(),
                        holder_id: holder.to_string(),
                        slots: 1,
                        ttl_ms: 1_000,
                    },
                    t0,
                )
                .await
                .expect("acquire decaying lease"),
            AcquireLeaseOutcome::Acquired(_)
        ));
    }

    let reaped = backend
        .leases()
        .reap_expired_leases(t0 + Duration::seconds(2))
        .await
        .expect("reap expired decaying leases");
    assert_eq!(reaped.reaped_leases, 2);
    assert_eq!(reaped.released_slots, 0);

    let disabled = backend
        .leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit::new("decay-toggle-audit", 2))
        .await
        .expect("disable decay");
    assert_eq!(disabled.active_slots, 0);
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(
                AcquireLeaseRequest {
                    tag: "decay-toggle-audit".to_string(),
                    holder_id: "h3".to_string(),
                    slots: 1,
                    ttl_ms: 5_000,
                },
                now_utc(),
            )
            .await
            .expect("acquire after disabling decay"),
        AcquireLeaseOutcome::Acquired(_)
    ));

    // 2. Changing decay rate crystallizes elapsed decay instead of rewriting history.
    let mut rate_cmd = UpsertConcurrencyLimit::new("decay-rate-change-audit", 10);
    rate_cmd.slot_decay_per_second = 1.0;
    backend
        .leases()
        .upsert_concurrency_limit(rate_cmd)
        .await
        .expect("upsert rate limit");
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(
                AcquireLeaseRequest {
                    tag: "decay-rate-change-audit".to_string(),
                    holder_id: "bulk".to_string(),
                    slots: 10,
                    ttl_ms: 60_000,
                },
                now_utc() - Duration::seconds(5),
            )
            .await
            .expect("acquire 10 slots 5s ago"),
        AcquireLeaseOutcome::Acquired(_)
    ));
    let mut new_rate = UpsertConcurrencyLimit::new("decay-rate-change-audit", 10);
    new_rate.slot_decay_per_second = 0.1;
    let updated = backend
        .leases()
        .upsert_concurrency_limit(new_rate)
        .await
        .expect("update decay rate");
    assert_eq!(updated.active_slots, 5);

    // 3. Overflow guards in acquire_lease (slots = i64::MAX, ttl_ms = i64::MAX).
    backend
        .leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit::new("overflow-audit", 2))
        .await
        .expect("upsert overflow limit");
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(
                AcquireLeaseRequest {
                    tag: "overflow-audit".to_string(),
                    holder_id: "one".to_string(),
                    slots: 1,
                    ttl_ms: 10_000,
                },
                now_utc(),
            )
            .await
            .expect("acquire 1"),
        AcquireLeaseOutcome::Acquired(_)
    ));
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(
                AcquireLeaseRequest {
                    tag: "overflow-audit".to_string(),
                    holder_id: "huge".to_string(),
                    slots: i64::MAX,
                    ttl_ms: 10_000,
                },
                now_utc(),
            )
            .await
            .expect("huge slots returns exhausted"),
        AcquireLeaseOutcome::Exhausted {
            active_slots: 1,
            max_slots: 2
        }
    ));
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(
                AcquireLeaseRequest {
                    tag: "overflow-audit".to_string(),
                    holder_id: "huge-ttl".to_string(),
                    slots: 1,
                    ttl_ms: i64::MAX,
                },
                now_utc(),
            )
            .await,
        Err(RustflowError::InvalidInput(_))
    ));

    // 4. Backwards clock skew must not rewind last_decay_at.
    let mut skew_cmd = UpsertConcurrencyLimit::new("decay-skew-audit", 2);
    skew_cmd.slot_decay_per_second = 1.0;
    backend
        .leases()
        .upsert_concurrency_limit(skew_cmd)
        .await
        .expect("upsert skew limit");
    let skew_base = now_utc();
    let skew_req = |h: &str| AcquireLeaseRequest {
        tag: "decay-skew-audit".to_string(),
        holder_id: h.to_string(),
        slots: 1,
        ttl_ms: 30_000,
    };
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(skew_req("a"), skew_base + Duration::seconds(10))
            .await
            .expect("skew acq 1"),
        AcquireLeaseOutcome::Acquired(_)
    ));
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(skew_req("b"), skew_base + Duration::seconds(5))
            .await
            .expect("skew acq 2"),
        AcquireLeaseOutcome::Acquired(_)
    ));
    assert!(matches!(
        backend
            .leases()
            .acquire_lease(skew_req("c"), skew_base + Duration::seconds(10))
            .await
            .expect("skew acq 3 exhausted"),
        AcquireLeaseOutcome::Exhausted { max_slots: 2, .. }
    ));
}

async fn conformance_audit_storage_hardening(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("audit", "hardening-flow"))
        .await
        .expect("upsert flow");
    let pool_a = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("audit-pool-a", "process"))
        .await
        .expect("upsert pool a");
    let pool_b = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("audit-pool-b", "process"))
        .await
        .expect("upsert pool b");
    let empty_pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("audit-pool-empty", "process"))
        .await
        .expect("upsert empty pool");

    // 1. u32::MAX claim limit on empty pool must not OOM or panic.
    let empty_claimed = backend
        .flow_runs()
        .claim_pending_flow_runs(empty_pool.id, u32::MAX, now_utc())
        .await
        .expect("claim with u32::MAX limit");
    assert!(empty_claimed.is_empty());

    // 2. Deployment with work_pool_id = None & concurrency_limit = 1 must still cap claims,
    //    and active runs on pool_a must block claims on pool_b for the same deployment.
    let dep = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: None,
            name: "audit-cross-pool-cap".to_string(),
            concurrency_limit: Some(1),
            ..UpsertDeployment::new(flow.id, "audit-cross-pool-cap")
        })
        .await
        .expect("upsert unpooled capped dep");
    let now = now_utc();
    let r1 = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: Some(dep.id),
            work_pool_id: Some(pool_a.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "cap-run-1".to_string(),
            initial_state: RunState::scheduled(Some(now - Duration::seconds(2))),
            parameters: json!({}),
            idempotency_key: Some("audit-idem-key-1".to_string()),
            skip_late_expiration: false,
        })
        .await
        .expect("create r1");
    let _r2 = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: Some(dep.id),
            work_pool_id: Some(pool_a.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "cap-run-2".to_string(),
            initial_state: RunState::scheduled(Some(now - Duration::seconds(1))),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("create r2");
    let _r3 = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: Some(dep.id),
            work_pool_id: Some(pool_b.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "cap-run-3-pool-b".to_string(),
            initial_state: RunState::scheduled(Some(now - Duration::seconds(1))),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("create r3");

    let claimed_a = backend
        .flow_runs()
        .claim_pending_flow_runs(pool_a.id, 5, now)
        .await
        .expect("claim pool a");
    assert_eq!(claimed_a.len(), 1);
    assert_eq!(claimed_a[0].id, r1.id);

    let claimed_b = backend
        .flow_runs()
        .claim_pending_flow_runs(pool_b.id, 5, now)
        .await
        .expect("claim pool b blocked by pool a");
    assert!(claimed_b.is_empty());

    // 3. Direct lookup by idempotency key.
    let by_key = backend
        .flow_runs()
        .get_flow_run_by_idempotency_key("audit-idem-key-1")
        .await
        .expect("lookup idempotency key");
    assert_eq!(by_key.as_ref().map(|r| r.id), Some(r1.id));
    assert!(
        backend
            .flow_runs()
            .get_flow_run_by_idempotency_key("audit-idem-missing")
            .await
            .expect("lookup missing key")
            .is_none()
    );

    // 4. Case-sensitive event prefix filtering across SQLite and PostgreSQL.
    backend
        .events()
        .insert_events_batch(&[
            Event {
                id: EventId::new(),
                name: "Order.Created".to_string(),
                resource_id: "o1".to_string(),
                resource_kind: "order".to_string(),
                payload: json!({}),
                occurred_at: now,
                received_at: now,
            },
            Event {
                id: EventId::new(),
                name: "order.created".to_string(),
                resource_id: "o2".to_string(),
                resource_kind: "order".to_string(),
                payload: json!({}),
                occurred_at: now,
                received_at: now,
            },
        ])
        .await
        .expect("insert case-sensitive events");
    let matched_events = backend
        .events()
        .list_events(
            &EventFilter {
                name_prefix: Some("Order.".to_string()),
                ..EventFilter::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("list case-sensitive events");
    assert_eq!(matched_events.len(), 1);
    assert_eq!(matched_events[0].name, "Order.Created");

    // 5. mark_bucket_triggered_if_due refuses unfired buckets whose window_end is still in the future.
    let auto = backend
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "audit-due-check".to_string(),
            enabled: true,
            trigger: TriggerSpec::Proactive {
                after_event_prefix: "a.".to_string(),
                expect_event_prefix: "b.".to_string(),
                resource_kind: None,
                within_ms: 5_000,
            },
            actions: vec![ActionSpec::LogAlert {
                level: "warn".to_string(),
                message: "due".to_string(),
            }],
        })
        .await
        .expect("upsert auto");
    backend
        .automations()
        .upsert_bucket(&AutomationBucket {
            automation_id: auto.id,
            bucket_key: "proactive:due-1".to_string(),
            count: 1,
            window_start: now,
            window_end: now + Duration::seconds(10),
            triggered_at: None,
        })
        .await
        .expect("upsert bucket");
    assert!(
        !backend
            .automations()
            .mark_bucket_triggered_if_due(auto.id, "proactive:due-1", now)
            .await
            .expect("not due yet")
    );
    assert!(
        backend
            .automations()
            .mark_bucket_triggered_if_due(auto.id, "proactive:due-1", now + Duration::seconds(10))
            .await
            .expect("now due")
    );

    // 6. mark_stale_workers_offline updates updated_at to current time (> cutoff).
    let stale_hb = now - Duration::seconds(120);
    let cutoff = now - Duration::seconds(60);
    let stale_worker = backend
        .workers()
        .register_worker(
            RegisterWorker::new(empty_pool.id, "stale-ts-worker"),
            stale_hb,
        )
        .await
        .expect("register stale worker");
    let count = backend
        .workers()
        .mark_stale_workers_offline(cutoff)
        .await
        .expect("mark stale offline");
    assert_eq!(count, 1);
    let listed = backend
        .workers()
        .list_workers_by_pool(empty_pool.id)
        .await
        .expect("list empty pool workers");
    let found = listed
        .iter()
        .find(|w| w.id == stale_worker.id)
        .expect("stale worker listed");
    assert_eq!(found.status, "offline");
    assert!(
        found.updated_at > cutoff,
        "expected updated_at ({}) > cutoff ({cutoff})",
        found.updated_at
    );
}

async fn conformance_artifacts_dag_logs_blocks_governance(backend: Arc<dyn StorageBackend>) {
    use rustflow_core::{
        ArtifactFilter, ArtifactKind, AuditLogEntry, AuditLogFilter, AuditLogId,
        CreateApiKeyRecord, CreateArtifact, LogFilter, Role, UpsertBlockDocument, UpsertBlockType,
        UpsertWorkspace,
    };

    // 1. Task DAG upstream_task_run_ids
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("m7", "dag-flow"))
        .await
        .expect("m7 flow");
    let run = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun::new(flow.id, "dag-run", RunState::running()))
        .await
        .expect("m7 run");
    let t1 = backend
        .task_runs()
        .create_task_run(CreateTaskRun::new(
            run.id,
            "extract",
            "extract",
            RunState::pending(),
        ))
        .await
        .expect("t1");
    let t2 = backend
        .task_runs()
        .create_task_run(CreateTaskRun {
            flow_run_id: run.id,
            task_key: "transform".to_string(),
            name: "transform".to_string(),
            cache_key: None,
            upstream_task_run_ids: vec![t1.id],
            initial_state: RunState::pending(),
            attempt: 1,
        })
        .await
        .expect("t2");
    assert_eq!(t2.upstream_task_run_ids, vec![t1.id]);
    let loaded_t2 = backend
        .task_runs()
        .get_task_run(t2.id)
        .await
        .expect("get t2");
    assert_eq!(loaded_t2.upstream_task_run_ids, vec![t1.id]);

    // 2. Artifacts CRUD + filter
    let art = backend
        .artifacts()
        .create_artifact(CreateArtifact {
            key: Some("summary".to_string()),
            kind: ArtifactKind::Markdown,
            flow_run_id: Some(run.id),
            task_run_id: Some(t2.id),
            description: Some("Daily summary".to_string()),
            data: json!({ "markdown": "# OK\nRows: 42" }),
        })
        .await
        .expect("create artifact");
    let arts = backend
        .artifacts()
        .list_artifacts(
            &ArtifactFilter {
                flow_run_id: Some(run.id),
                kind: Some(ArtifactKind::Markdown),
                ..Default::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("list artifacts");
    assert_eq!(arts.len(), 1);
    assert_eq!(arts[0].id, art.id);
    assert!(
        backend
            .artifacts()
            .delete_artifact(art.id)
            .await
            .expect("delete artifact")
    );

    // 3. Cross-run LogRepo::query_logs with level/task/search/time filters
    let base = now_utc();
    backend
        .logs()
        .insert_logs_batch(&[
            LogEntry {
                id: Uuid::now_v7(),
                flow_run_id: Some(run.id),
                task_run_id: Some(t1.id),
                level: "INFO".to_string(),
                message: "extracted 100% rows".to_string(),
                logger_name: "etl.extract".to_string(),
                timestamp: base,
            },
            LogEntry {
                id: Uuid::now_v7(),
                flow_run_id: Some(run.id),
                task_run_id: Some(t2.id),
                level: "ERROR".to_string(),
                message: "schema mismatch detected".to_string(),
                logger_name: "etl.transform".to_string(),
                timestamp: base + Duration::seconds(1),
            },
        ])
        .await
        .expect("insert logs");
    let err_logs = backend
        .logs()
        .query_logs(
            &LogFilter {
                level: Some("error".to_string()),
                task_run_id: Some(t2.id),
                search: Some("mismatch".to_string()),
                ..Default::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("query error logs");
    assert_eq!(err_logs.len(), 1);
    let pct_logs = backend
        .logs()
        .query_logs(
            &LogFilter {
                search: Some("100%".to_string()),
                ..Default::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("query literal percent");
    assert_eq!(pct_logs.len(), 1);

    let mut warnings = ["WARN", "Warning"].map(|level| LogEntry {
        id: Uuid::now_v7(),
        flow_run_id: Some(run.id),
        task_run_id: Some(t1.id),
        level: level.to_string(),
        message: format!("check {level}"),
        logger_name: "etl.extract".into(),
        timestamp: base + Duration::seconds(2),
    });
    backend.logs().insert_logs_batch(&warnings).await.unwrap();
    warnings.sort_by_key(|log| log.id);
    for level in ["warn", " WARNING "] {
        let matches = backend
            .logs()
            .query_logs(
                &LogFilter {
                    flow_run_id: Some(run.id),
                    level: Some(level.into()),
                    search: Some("CHECK".into()),
                    since: Some(base + Duration::seconds(2)),
                    until: Some(base + Duration::seconds(2)),
                    ..Default::default()
                },
                Pagination::new(10, 0),
            )
            .await
            .unwrap();
        assert_eq!(matches, warnings, "log level {level}");
    }

    // 4. Blocks & custom block types
    let bt = backend
        .blocks()
        .upsert_block_type(UpsertBlockType {
            slug: "custom-api".to_string(),
            display_name: "Custom API".to_string(),
            description: Some("External API config".to_string()),
            schema: json!({ "type": "object", "properties": { "token": { "type": "string" } } }),
            secret_fields: vec!["token".to_string()],
        })
        .await
        .expect("upsert block type");
    assert_eq!(bt.slug, "custom-api");
    let bdoc = backend
        .blocks()
        .upsert_block_document(UpsertBlockDocument {
            block_type_slug: "custom-api".to_string(),
            name: "prod".to_string(),
            data: json!({ "token": "enc-placeholder" }),
            description: None,
        })
        .await
        .expect("upsert block doc");
    assert_eq!(bdoc.name, "prod");
    assert!(
        backend
            .blocks()
            .get_block_document("custom-api", "prod")
            .await
            .expect("get block")
            .is_some()
    );
    assert!(
        backend
            .blocks()
            .delete_block_document("custom-api", "prod")
            .await
            .expect("delete block")
    );

    let rules = backend.automations();
    let before = rules.automation_revision().await.unwrap().unwrap();
    // 5. Automation delete
    let auto = backend
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "m7-deletable".to_string(),
            enabled: true,
            trigger: TriggerSpec::Reactive {
                event_name_prefix: "rustflow.test".to_string(),
                resource_kind: None,
                resource_id: None,
                threshold: 1,
                within_ms: 1000,
                group_by_resource: false,
            },
            actions: vec![ActionSpec::LogAlert {
                level: "info".to_string(),
                message: "hi".to_string(),
            }],
        })
        .await
        .expect("upsert auto");
    let inserted = rules.automation_revision().await.unwrap().unwrap();
    assert!(inserted > before);
    assert!(
        backend
            .automations()
            .delete_automation(auto.id)
            .await
            .expect("delete auto")
    );

    assert!(rules.automation_revision().await.unwrap().unwrap() > inserted);
    // 6. Governance (workspaces, API keys, audit logs)
    backend
        .governance()
        .upsert_workspace(UpsertWorkspace {
            name: "analytics".to_string(),
            description: Some("Data team".to_string()),
        })
        .await
        .expect("upsert workspace");
    let workspaces = backend
        .governance()
        .list_workspaces()
        .await
        .expect("list ws");
    assert!(workspaces.iter().any(|w| w.name == "default"));
    assert!(workspaces.iter().any(|w| w.name == "analytics"));
    assert!(
        backend
            .governance()
            .delete_workspace("default")
            .await
            .is_err()
    );
    assert!(
        backend
            .governance()
            .delete_workspace("analytics")
            .await
            .expect("del analytics")
    );

    assert!(!backend.governance().has_active_api_keys().await.unwrap());
    let key = backend
        .governance()
        .create_api_key(CreateApiKeyRecord {
            name: "ci-key".to_string(),
            key_prefix: "rf_12345".to_string(),
            key_hash: "hash-ci-key-unique".to_string(),
            role: Role::Operator,
            workspace: "default".to_string(),
            expires_at: None,
        })
        .await
        .expect("create api key");
    assert!(backend.governance().has_active_api_keys().await.unwrap());
    let found = backend
        .governance()
        .find_api_key_by_hash("hash-ci-key-unique")
        .await
        .expect("find key")
        .expect("present");
    assert_eq!(found.id, key.id);
    assert!(
        backend
            .governance()
            .revoke_api_key(key.id)
            .await
            .expect("revoke key")
    );
    assert!(!backend.governance().has_active_api_keys().await.unwrap());
    assert!(
        backend.governance().has_any_api_keys().await.unwrap(),
        "has_any_api_keys must remain true after revoking sole key to prevent fail-open auth"
    );

    // Guarded revocation prevents losing the last active global (`*`) admin even if a scoped admin exists.
    let global_admin = backend
        .governance()
        .create_api_key(CreateApiKeyRecord {
            name: "global-admin".to_string(),
            key_prefix: "rf_global".to_string(),
            key_hash: "hash-global-admin-unique".to_string(),
            role: Role::Admin,
            workspace: "*".to_string(),
            expires_at: None,
        })
        .await
        .expect("create global admin");
    let scoped_admin = backend
        .governance()
        .create_api_key(CreateApiKeyRecord {
            name: "scoped-admin".to_string(),
            key_prefix: "rf_scoped".to_string(),
            key_hash: "hash-scoped-admin-unique".to_string(),
            role: Role::Admin,
            workspace: "team-a".to_string(),
            expires_at: None,
        })
        .await
        .expect("create scoped admin");
    assert!(matches!(
        backend
            .governance()
            .revoke_api_key_guarded(global_admin.id, false)
            .await,
        Err(RustflowError::Conflict(_))
    ));
    assert!(
        backend
            .governance()
            .revoke_api_key_guarded(scoped_admin.id, false)
            .await
            .expect("revoking scoped admin allowed when global admin remains")
    );
    assert!(
        backend
            .governance()
            .revoke_api_key_guarded(global_admin.id, true)
            .await
            .expect("revoking global admin allowed with static admin")
    );

    backend
        .governance()
        .insert_audit_log(&AuditLogEntry {
            id: AuditLogId::new(),
            actor: "admin".to_string(),
            role: "admin".to_string(),
            workspace: "default".to_string(),
            method: "POST".to_string(),
            path: "/api/v1/blocks".to_string(),
            status_code: 200,
            resource_kind: Some("block".to_string()),
            resource_id: Some("prod".to_string()),
            detail: None,
            occurred_at: base,
        })
        .await
        .expect("insert audit");
    let audits = backend
        .governance()
        .list_audit_logs(
            &AuditLogFilter {
                actor: Some("admin".to_string()),
                method: Some("post".to_string()),
                ..Default::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .expect("list audit");
    assert_eq!(audits.len(), 1);
}

async fn conformance_resilience_recovery_queries(backend: Arc<dyn StorageBackend>) {
    use rustflow_core::MisfirePolicy;

    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("m10", "resilience-flow"))
        .await
        .expect("m10 flow");
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("m10-pool", "process"))
        .await
        .expect("m10 pool");

    // 1. Deployment misfire policy & recovery window round-trip + negative validation.
    let dep = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id: flow.id,
            work_pool_id: Some(pool.id),
            name: "resilient-dep".to_string(),
            misfire_policy: MisfirePolicy::CatchUpAll,
            catchup_window_secs: Some(900),
            late_run_expiration_secs: Some(1800),
            ..UpsertDeployment::new(flow.id, "resilient-dep")
        })
        .await
        .expect("upsert resilient dep");
    assert_eq!(dep.misfire_policy, MisfirePolicy::CatchUpAll);
    assert_eq!(dep.catchup_window_secs, Some(900));
    assert_eq!(dep.late_run_expiration_secs, Some(1800));

    let fetched_dep = backend
        .deployments()
        .get_deployment(dep.id)
        .await
        .expect("get resilient dep");
    assert_eq!(fetched_dep.misfire_policy, MisfirePolicy::CatchUpAll);
    assert_eq!(fetched_dep.catchup_window_secs, Some(900));
    assert_eq!(fetched_dep.late_run_expiration_secs, Some(1800));

    let neg_catchup = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            catchup_window_secs: Some(-1),
            ..UpsertDeployment::new(flow.id, "bad-catchup")
        })
        .await;
    assert!(neg_catchup.is_err());

    let neg_expire = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            late_run_expiration_secs: Some(-5),
            ..UpsertDeployment::new(flow.id, "bad-expire")
        })
        .await;
    assert!(neg_expire.is_err());

    // 2. Worker session tracking, stale worker detection (offline + re-registered session), and requeue clearing.
    let now = now_utc();
    let w1 = backend
        .workers()
        .register_worker(RegisterWorker::new(pool.id, "m10-w1"), now)
        .await
        .expect("register m10-w1");

    let run_a = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: Some(dep.id),
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "m10-run-a".to_string(),
            initial_state: RunState::scheduled(Some(now - Duration::seconds(10))),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("create run_a");

    let overdue = backend
        .flow_runs()
        .list_overdue_scheduled_runs(now, 200)
        .await
        .expect("list overdue");
    assert!(overdue.iter().any(|r| r.id == run_a.id));

    let other_pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("other-worker-pool", "process"))
        .await
        .unwrap();
    let outsider = backend
        .workers()
        .register_worker(RegisterWorker::new(other_pool.id, "outsider"), now)
        .await
        .unwrap();
    for (worker, session) in [
        (Some(outsider.id), outsider.session_id),
        (Some(outsider.id), None),
        (None, w1.session_id),
    ] {
        let result = backend
            .flow_runs()
            .claim_pending_flow_runs_for_worker_session(pool.id, worker, session, 1, now)
            .await;
        assert!(
            matches!(result, Err(RustflowError::InvalidInput(_))),
            "unexpected claim: {result:?}"
        );
    }
    // A pause may race with the caller's initial read of the pool.
    let mut pool_update = UpsertWorkPool::new(&pool.name, "process");
    pool_update.paused = true;
    backend
        .work_pools()
        .upsert_work_pool(pool_update.clone())
        .await
        .unwrap();
    assert!(
        backend
            .flow_runs()
            .claim_pending_flow_runs(pool.id, 1, now)
            .await
            .unwrap()
            .is_empty()
    );
    pool_update.paused = false;
    backend
        .work_pools()
        .upsert_work_pool(pool_update)
        .await
        .unwrap();
    assert_eq!(
        backend
            .flow_runs()
            .get_flow_run(run_a.id)
            .await
            .unwrap()
            .version,
        run_a.version
    );

    let claimed = backend
        .flow_runs()
        .claim_pending_flow_runs_for_worker(pool.id, Some(w1.id), 1, now)
        .await
        .expect("claim for w1");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, run_a.id);
    assert_eq!(claimed[0].worker_id, Some(w1.id));

    // Pending run updated right now is not stale for an earlier cutoff, but is stale for a future cutoff.
    assert!(
        backend
            .flow_runs()
            .list_stale_pending_flow_runs(now - Duration::seconds(60), 200)
            .await
            .expect("list stale pending earlier cutoff")
            .iter()
            .all(|r| r.id != run_a.id)
    );
    assert!(
        backend
            .flow_runs()
            .list_stale_pending_flow_runs(now + Duration::seconds(60), 200)
            .await
            .expect("list stale pending future cutoff")
            .iter()
            .any(|r| r.id == run_a.id)
    );
    assert!(
        backend
            .flow_runs()
            .list_active_runs_with_stale_worker(200)
            .await
            .expect("active stale none")
            .iter()
            .all(|r| r.id != run_a.id)
    );

    // Re-registering the same worker name creates a new session_id -> previous session's run becomes stale.
    let w1_restarted = backend
        .workers()
        .register_worker(RegisterWorker::new(pool.id, "m10-w1"), now)
        .await
        .expect("re-register m10-w1");
    assert_eq!(w1_restarted.id, w1.id);
    let stale_after_restart = backend
        .flow_runs()
        .list_active_runs_with_stale_worker(200)
        .await
        .expect("stale after worker restart");
    assert!(stale_after_restart.iter().any(|r| r.id == run_a.id));

    // Requeue to Scheduled clears worker_id & worker_session_id so it is no longer treated as stale.
    let requeued = backend
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: run_a.id,
            expected_version: claimed[0].version,
            state: RunState::scheduled(Some(now)),
            reason: Some("requeued".to_string()),
        })
        .await
        .expect("requeue run_a");
    assert_eq!(requeued.worker_id, None);
    assert_eq!(requeued.start_time, None);
    assert!(
        backend
            .flow_runs()
            .list_active_runs_with_stale_worker(200)
            .await
            .expect("no stale after requeue")
            .iter()
            .all(|r| r.id != run_a.id)
    );

    // Re-claim, mark worker offline -> detected as stale via w.status = 'offline'.
    let claimed2 = backend
        .flow_runs()
        .claim_pending_flow_runs_for_worker(pool.id, Some(w1_restarted.id), 1, now)
        .await
        .expect("re-claim for w1");
    assert_eq!(claimed2.len(), 1);
    backend
        .workers()
        .heartbeat_worker(w1_restarted.id, "offline", now)
        .await
        .expect("mark offline");
    assert!(
        backend
            .flow_runs()
            .list_active_runs_with_stale_worker(200)
            .await
            .expect("stale when worker offline")
            .iter()
            .any(|r| r.id == run_a.id)
    );

    // Verify list_due_scheduled_runs_by_deployment returns only due Scheduled runs for that deployment.
    let due_dep = backend
        .deployments()
        .upsert_deployment(UpsertDeployment::new(flow.id, "due-query-dep"))
        .await
        .expect("due dep");
    let due_run = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: Some(due_dep.id),
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "due-now".to_string(),
            initial_state: RunState::scheduled(Some(now - chrono::Duration::seconds(5))),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("due run");
    let _future_run = backend
        .flow_runs()
        .create_flow_run(CreateFlowRun {
            flow_id: flow.id,
            deployment_id: Some(due_dep.id),
            work_pool_id: Some(pool.id),
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "future-later".to_string(),
            initial_state: RunState::scheduled(Some(now + chrono::Duration::seconds(60))),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        })
        .await
        .expect("future run");
    let due_list = backend
        .flow_runs()
        .list_due_scheduled_runs_by_deployment(due_dep.id, now, 10)
        .await
        .expect("list due");
    assert_eq!(due_list.len(), 1);
    assert_eq!(due_list[0].id, due_run.id);

    // Verify storage-layer acquire_lease and renew_lease reject TTLs > MAX_LEASE_TTL_MS.
    backend
        .leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit {
            tag: "ttl-bound-tag".to_string(),
            max_slots: 2,
            slot_decay_per_second: 0.0,
            active: true,
        })
        .await
        .expect("upsert limit");
    let err = backend
        .leases()
        .acquire_lease(
            AcquireLeaseRequest {
                tag: "ttl-bound-tag".to_string(),
                holder_id: "h1".to_string(),
                slots: 1,
                ttl_ms: rustflow_core::MAX_LEASE_TTL_MS + 1,
            },
            now,
        )
        .await
        .expect_err("oversized acquire_lease ttl must fail");
    assert!(matches!(err, RustflowError::InvalidInput(_)));

    let acquired = backend
        .leases()
        .acquire_lease(
            AcquireLeaseRequest {
                tag: "ttl-bound-tag".to_string(),
                holder_id: "h1".to_string(),
                slots: 1,
                ttl_ms: 5_000,
            },
            now,
        )
        .await
        .expect("valid acquire_lease");
    let AcquireLeaseOutcome::Acquired(lease) = acquired else {
        panic!("expected acquired lease");
    };
    let renew_err = backend
        .leases()
        .renew_lease(
            lease.id,
            now + chrono::Duration::milliseconds(rustflow_core::MAX_LEASE_TTL_MS + 1_000),
            now,
        )
        .await
        .expect_err("oversized renew_lease ttl must fail");
    assert!(matches!(renew_err, RustflowError::InvalidInput(_)));
    let _ = backend.leases().release_lease(lease.id).await;
}

async fn conformance_automation_dedup_and_saturated_queue_claiming(
    backend: Arc<dyn StorageBackend>,
) {
    let now = now_utc();
    let window_end = now + Duration::seconds(60);

    // 1. Reactive bucket event_id deduplication.
    let auto = backend
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "dedup-conformance-auto".to_string(),
            enabled: true,
            trigger: TriggerSpec::Reactive {
                event_name_prefix: "test.dedup".to_string(),
                resource_kind: None,
                resource_id: None,
                threshold: 2,
                within_ms: 60_000,
                group_by_resource: false,
            },
            actions: vec![ActionSpec::LogAlert {
                level: "info".to_string(),
                message: "fired".to_string(),
            }],
        })
        .await
        .expect("upsert dedup auto");

    let first = backend
        .automations()
        .increment_or_reset_reactive_bucket_dedup(
            auto.id,
            "reactive:global",
            now,
            window_end,
            Some("evt-1"),
        )
        .await
        .expect("first evt-1");
    assert_eq!(first.count, 1);

    let dup = backend
        .automations()
        .increment_or_reset_reactive_bucket_dedup(
            auto.id,
            "reactive:global",
            now + Duration::seconds(1),
            window_end,
            Some("evt-1"),
        )
        .await
        .expect("dup evt-1");
    assert_eq!(dup.count, 1, "duplicate event_id must not increment count");

    let second = backend
        .automations()
        .increment_or_reset_reactive_bucket_dedup(
            auto.id,
            "reactive:global",
            now + Duration::seconds(2),
            window_end,
            Some("evt-2"),
        )
        .await
        .expect("evt-2");
    assert_eq!(second.count, 2);

    assert!(
        backend
            .automations()
            .mark_bucket_triggered(auto.id, "reactive:global", now + Duration::seconds(3))
            .await
            .expect("mark triggered")
    );
    let dup_after_trigger = backend
        .automations()
        .increment_or_reset_reactive_bucket_dedup(
            auto.id,
            "reactive:global",
            now + Duration::seconds(4),
            window_end + Duration::seconds(60),
            Some("evt-2"),
        )
        .await
        .expect("dup evt-2 after trigger");
    assert_eq!(
        dup_after_trigger.count, 2,
        "duplicate event_id after trigger must not reset count"
    );
    assert!(
        dup_after_trigger.triggered_at.is_some(),
        "duplicate event_id after trigger must not clear triggered_at"
    );

    let third = backend
        .automations()
        .increment_or_reset_reactive_bucket_dedup(
            auto.id,
            "reactive:global",
            now + Duration::seconds(5),
            window_end + Duration::seconds(60),
            Some("evt-3"),
        )
        .await
        .expect("evt-3 after trigger");
    assert_eq!(third.count, 1);
    assert!(third.triggered_at.is_none());

    // 2. Saturated high-priority queue with 60 due runs must not starve lower-priority queue.
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("batch3", "sat-claim-flow"))
        .await
        .expect("sat flow");
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("sat-claim-pool", "process"))
        .await
        .expect("sat pool");
    let sat_q = backend
        .work_queues()
        .upsert_work_queue(UpsertWorkQueue {
            work_pool_id: pool.id,
            name: "sat-q".to_string(),
            priority: 1,
            concurrency_limit: Some(1),
            paused: false,
            description: None,
        })
        .await
        .expect("sat queue");
    let free_q = backend
        .work_queues()
        .upsert_work_queue(UpsertWorkQueue {
            work_pool_id: pool.id,
            name: "free-q".to_string(),
            priority: 10,
            concurrency_limit: None,
            paused: false,
            description: None,
        })
        .await
        .expect("free queue");

    for i in 0..60 {
        let mut cmd = CreateFlowRun::new(
            flow.id,
            format!("sat-run-{i}"),
            RunState::scheduled(Some(now - Duration::seconds(120 - i))),
        );
        cmd.work_pool_id = Some(pool.id);
        cmd.work_queue_id = Some(sat_q.id);
        backend
            .flow_runs()
            .create_flow_run(cmd)
            .await
            .expect("create sat run");
    }

    let mut free_cmd = CreateFlowRun::new(
        flow.id,
        "free-run-0",
        RunState::scheduled(Some(now - Duration::seconds(10))),
    );
    free_cmd.work_pool_id = Some(pool.id);
    free_cmd.work_queue_id = Some(free_q.id);
    let free_run = backend
        .flow_runs()
        .create_flow_run(free_cmd)
        .await
        .expect("create free run");

    let claimed = backend
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 2, now)
        .await
        .expect("claim across saturated and free queues");
    assert_eq!(
        claimed.len(),
        2,
        "must claim 1 from sat-q and 1 from free-q"
    );
    assert_eq!(
        claimed
            .iter()
            .filter(|r| r.work_queue_id == Some(sat_q.id))
            .count(),
        1
    );
    assert!(claimed.iter().any(|r| r.id == free_run.id));

    let extra = backend
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 5, now)
        .await
        .expect("claim again while sat-q is at cap");
    assert!(extra.is_empty(), "sat-q cap=1 must stay enforced");
}

async fn conformance_atomic_reactive_trigger_and_event_dedup(backend: Arc<dyn StorageBackend>) {
    let now = now_utc();
    let window_end = now + Duration::seconds(60);

    let auto1 = backend
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "atomic-t1-auto".to_string(),
            enabled: true,
            trigger: TriggerSpec::Reactive {
                event_name_prefix: "atomic.t1".to_string(),
                resource_kind: None,
                resource_id: None,
                threshold: 1,
                within_ms: 60_000,
                group_by_resource: false,
            },
            actions: vec![ActionSpec::LogAlert {
                level: "info".to_string(),
                message: "fired".to_string(),
            }],
        })
        .await
        .expect("upsert atomic t1");

    // A failed child insert must roll back the dedup receipt and trigger too.
    use rustflow_storage::{Lane, PendingAction};
    let id = |n| PendingAction {
        id: format!("job-{n}"),
        snapshot: format!("payload-{n}"),
    };
    let rules = backend.automations();
    let queue = backend.events();
    let record = |jobs| {
        rules.record_reactive_with_actions(
            auto1.id,
            "test-actions",
            "once",
            now,
            window_end,
            1,
            3600,
            jobs,
        )
    };
    let bad = [id(0), id(0)];
    assert!(record(&bad).await.is_err());
    assert_eq!(queue.queue_depth(Lane::Action).await.unwrap().pending, 0);
    let good = [id(0), id(1)];
    assert!(record(&good).await.unwrap());
    assert!(!record(&good).await.unwrap());
    let t = now_utc().timestamp_millis() + 50;
    let first = queue.claim_jobs(Lane::Action, t, 8).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].id, "job-0");
    assert!(!format!("{:?}", first[0]).contains("payload-0"));
    assert!(
        queue
            .claim_jobs(Lane::Action, t, 8)
            .await
            .unwrap()
            .is_empty()
    );
    let recovered = queue.claim_jobs(Lane::Action, t + 60_001, 8).await.unwrap();
    assert_eq!(recovered[0].body.as_deref(), Some("payload-0"));
    assert!(!queue.finish_job(&first[0]).await.unwrap());
    assert!(queue.finish_job(&recovered[0]).await.unwrap());
    let second = queue.claim_jobs(Lane::Action, t + 60_002, 8).await.unwrap();
    assert_eq!(second[0].id, "job-1");
    assert!(queue.finish_job(&second[0]).await.unwrap());

    // 1. Concurrent threshold=1 burst with 10 distinct event IDs must fire EXACTLY 10 times (zero swallowed triggers).
    let mut set = JoinSet::new();
    for i in 0..10 {
        let b = backend.clone();
        let aid = auto1.id;
        set.spawn(async move {
            b.automations()
                .record_reactive_event_and_maybe_trigger(
                    aid,
                    "reactive:global",
                    &format!("burst-t1-{i}"),
                    now,
                    window_end,
                    1,
                    3600,
                )
                .await
                .expect("record burst")
        });
    }
    let mut fired_t1 = 0usize;
    while let Some(res) = set.join_next().await {
        if res.expect("join") {
            fired_t1 += 1;
        }
    }
    assert_eq!(fired_t1, 10, "threshold=1 burst must not swallow triggers");

    // 2. Interleaved redelivery E1 -> E2 -> E1 for threshold=3 must NOT reach 3.
    let auto3 = backend
        .automations()
        .upsert_automation(UpsertAutomation {
            name: "atomic-t3-auto".to_string(),
            enabled: true,
            trigger: TriggerSpec::Reactive {
                event_name_prefix: "atomic.t3".to_string(),
                resource_kind: None,
                resource_id: None,
                threshold: 3,
                within_ms: 60_000,
                group_by_resource: false,
            },
            actions: vec![ActionSpec::LogAlert {
                level: "info".to_string(),
                message: "fired".to_string(),
            }],
        })
        .await
        .expect("upsert atomic t3");
    assert!(
        !backend
            .automations()
            .record_reactive_event_and_maybe_trigger(
                auto3.id,
                "reactive:global",
                "e1",
                now,
                window_end,
                3,
                3600
            )
            .await
            .unwrap()
    );
    assert!(
        !backend
            .automations()
            .record_reactive_event_and_maybe_trigger(
                auto3.id,
                "reactive:global",
                "e2",
                now,
                window_end,
                3,
                3600
            )
            .await
            .unwrap()
    );
    assert!(
        !backend
            .automations()
            .record_reactive_event_and_maybe_trigger(
                auto3.id,
                "reactive:global",
                "e1",
                now,
                window_end,
                3,
                3600
            )
            .await
            .unwrap(),
        "interleaved redelivery of e1 must not double-count"
    );
    assert!(
        backend
            .automations()
            .record_reactive_event_and_maybe_trigger(
                auto3.id,
                "reactive:global",
                "e3",
                now,
                window_end,
                3,
                3600
            )
            .await
            .unwrap(),
        "third distinct event e3 must fire threshold=3"
    );

    // 3. Proactive event dedup helper.
    assert!(
        backend
            .automations()
            .claim_automation_event_once(auto3.id, "pro-1", now, 3600)
            .await
            .unwrap()
    );
    assert!(
        !backend
            .automations()
            .claim_automation_event_once(auto3.id, "pro-1", now, 3600)
            .await
            .unwrap()
    );
    // A rule with a shorter retention period must not expire other rules' IDs.
    let later = now + Duration::seconds(61);
    let repo = backend.automations();
    assert!(
        repo.claim_automation_event_once(auto1.id, "short", later, 60)
            .await
            .unwrap()
    );
    assert!(
        !repo
            .claim_automation_event_once(auto3.id, "pro-1", later, 3600)
            .await
            .unwrap()
    );

    // An idle automation can receive its first duplicate after retention expired,
    // without any intervening event to trigger a cleanup pass.
    let expired = later + Duration::seconds(3601);
    assert!(
        repo.claim_automation_event_once(auto3.id, "pro-1", expired, 3600)
            .await
            .unwrap()
    );
    assert!(
        !repo
            .claim_automation_event_once(auto3.id, "pro-1", expired, 3600)
            .await
            .unwrap()
    );
    assert!(
        repo.record_reactive_event_and_maybe_trigger(
            auto1.id,
            "reactive:global",
            "short",
            expired,
            expired + Duration::minutes(1),
            1,
            60,
        )
        .await
        .unwrap()
    );
    assert!(matches!(
        repo.claim_automation_event_once(auto1.id, "bad-window", now, i64::MAX)
            .await,
        Err(RustflowError::InvalidInput(_))
    ));

    let key = "proactive:res-1";
    let arm = |id, end| repo.record_proactive_event(auto3.id, key, id, now, Some(end), 3600);
    assert!(arm("start", window_end).await.unwrap());
    assert!(!arm("start", expired).await.unwrap());
    assert_eq!(
        repo.get_bucket(auto3.id, key)
            .await
            .unwrap()
            .unwrap()
            .window_end,
        window_end
    );
    assert!(
        repo.record_proactive_event(auto3.id, key, "end", now, None, 3600)
            .await
            .unwrap()
    );
    assert!(!arm("start", window_end).await.unwrap());
    assert!(repo.get_bucket(auto3.id, key).await.unwrap().is_none());
    assert!(arm("restart", expired).await.unwrap());
    assert!(
        !repo
            .record_proactive_event(auto3.id, key, "end", now, None, 3600)
            .await
            .unwrap()
    );
    assert_eq!(
        repo.get_bucket(auto3.id, key)
            .await
            .unwrap()
            .unwrap()
            .window_end,
        expired
    );
}

#[tokio::test]
async fn sqlite_file_wal_conformance() {
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path().join("rustflow_conformance.db");
    let storage = SqliteStorage::connect(&db_path, 4, 5_000, true)
        .await
        .expect("connect sqlite wal");
    run_full_conformance_suite(Arc::new(storage)).await;
}

#[tokio::test]
async fn sqlite_memory_conformance() {
    let storage = SqliteStorage::connect_in_memory(5_000, true)
        .await
        .expect("connect sqlite memory");
    run_full_conformance_suite(Arc::new(storage)).await;
}

#[tokio::test]
#[ignore = "Requires RUSTFLOW_TEST_POSTGRES_URL pointing to a running PostgreSQL instance"]
async fn postgres_conformance() {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_URL")
        .expect("RUSTFLOW_TEST_POSTGRES_URL must be set to run postgres_conformance");

    let schema = format!("rustflow_test_{}", Uuid::now_v7().simple());
    let admin_pool = PgPool::connect(&url)
        .await
        .expect("connect postgres admin pool");

    admin_pool
        .execute(AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
        .await
        .expect("create isolated test schema");

    let result = tokio::spawn({
        let url = url.clone();
        let schema = schema.clone();
        let locks = admin_pool.clone();
        async move {
            let options = PgConnectOptions::from_str(&url)
                .expect("parse postgres url")
                .options([("search_path", schema.as_str())]);

            let storage = PostgresStorage::connect_with_options(options, 16, 2, 10, true)
                .await
                .expect("connect isolated postgres storage");
            let storage = Arc::new(storage);
            run_full_conformance_suite(storage.clone()).await;
            claim_contention::changing_limits(storage.as_ref(), &locks).await;
            claim_contention::many_limits(storage).await;
        }
    })
    .await;

    // Always clean up the ephemeral test schema, even if a conformance assertion panics.
    let drop_res = admin_pool
        .execute(AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
        )))
        .await;
    admin_pool.close().await;

    if let Err(err) = drop_res {
        eprintln!("warning: failed to drop temporary schema {schema}: {err}");
    }

    if let Err(panic_err) = result {
        std::panic::resume_unwind(panic_err.into_panic());
    }
}

async fn check_durable_claims(storage: &dyn StorageBackend) {
    use rustflow_storage::Lane;
    let events = storage.events();
    let now = now_utc();
    let event = Event {
        id: EventId::new(),
        name: "check.outbox".into(),
        resource_id: "1".into(),
        resource_kind: "test".into(),
        payload: json!({"n":1}),
        occurred_at: now,
        received_at: now,
    };
    if storage.backend_name() == "postgres" {
        let mut batch: Vec<_> = (0..513)
            .map(|i| Event {
                id: EventId::new(),
                resource_id: i.to_string(),
                payload: json!({"n":i,"label":"测试","tags":[true,null]}),
                ..event.clone()
            })
            .collect();
        let last = batch[512].id;
        batch[512].id = batch[0].id;
        assert!(events.insert_events_batch(&batch).await.is_err());
        assert!(events.get_event(batch[0].id).await.is_err());
        assert_eq!(events.queue_depth(Lane::Evaluate).await.unwrap().pending, 0);
        batch[512].id = last;
        assert_eq!(events.insert_events_batch(&batch).await.unwrap(), 513);
        assert_eq!(
            events.get_event(batch[511].id).await.unwrap().payload,
            batch[511].payload
        );
        for kind in [Lane::Publish, Lane::Evaluate] {
            for expected in batch.chunks(128) {
                let jobs = events
                    .claim_jobs(kind, now_utc().timestamp_millis() + 1000, 128)
                    .await
                    .unwrap();
                assert_eq!(jobs.len(), expected.len());
                for (job, event) in jobs.iter().zip(expected) {
                    assert_eq!(job.id, event.id.to_string());
                    assert!(events.finish_job(job).await.unwrap());
                }
            }
        }
    }
    let rows: Vec<_> = (0..4)
        .map(|i| Event {
            id: EventId::new(),
            resource_id: format!("ack-{i}"),
            ..event.clone()
        })
        .collect();
    events.insert_events_batch(&rows).await.unwrap();
    let ids: Vec<_> = rows.iter().map(|row| row.id).collect();
    assert_eq!(events.get_events(&ids).await.unwrap().len(), 4);
    for lane in [Lane::Publish, Lane::Evaluate] {
        let t = now_utc().timestamp_millis() + 100;
        let jobs = events.claim_jobs(lane, t, 4).await.unwrap();
        let renewed = events.claim_jobs(lane, t + 60001, 1).await.unwrap();
        assert_eq!(events.finish_jobs(&jobs[..3]).await.unwrap(), 2);
        assert_eq!(events.queue_depth(lane).await.unwrap().pending, 2);
        assert_eq!(events.finish_jobs(&jobs).await.unwrap(), 1);
        assert_eq!(events.finish_jobs(&renewed).await.unwrap(), 1);
        assert_eq!(events.finish_jobs(&[]).await.unwrap(), 0);
    }
    // A later error must roll back both the event and the pending work.
    assert!(
        events
            .insert_events_batch(&[event.clone(), event.clone()])
            .await
            .is_err()
    );
    assert_eq!(events.queue_depth(Lane::Publish).await.unwrap().pending, 0);
    events
        .insert_events_batch(std::slice::from_ref(&event))
        .await
        .unwrap();
    assert_eq!(
        events.get_event(event.id).await.unwrap().payload,
        event.payload
    );
    for kind in [Lane::Publish, Lane::Evaluate] {
        let t = now_utc().timestamp_millis() + 100;
        let (a, b) = tokio::join!(events.claim_jobs(kind, t, 2), events.claim_jobs(kind, t, 2));
        let mut claimed = a.unwrap();
        claimed.extend(b.unwrap());
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, event.id.to_string());
        let mut renewed = events.claim_jobs(kind, t + 60_001, 1).await.unwrap();
        let job = renewed.pop().unwrap();
        assert!(!events.finish_job(&claimed[0]).await.unwrap());
        assert!(
            events
                .retry_job(&job, t + 70_000, "retry", false)
                .await
                .unwrap()
        );
        assert!(
            events
                .claim_jobs(kind, t + 69_999, 1)
                .await
                .unwrap()
                .is_empty()
        );
        let job = events
            .claim_jobs(kind, t + 70_000, 1)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(job.attempts, 3);
        assert!(events.retry_job(&job, t, "exhausted", true).await.unwrap());
        let letters = events.dead_letters(0, 10).await.unwrap();
        assert_eq!(letters.len(), 1);
        let replay = rustflow_storage::ReplayRequest {
            kind: kind.name().into(),
            job_id: job.id.clone(),
            replays: 0,
            reason: "incident 42 reviewed".into(),
        };
        let (a, b) = tokio::join!(
            events.replay(&replay, "first"),
            events.replay(&replay, "second")
        );
        assert_ne!(a.unwrap(), b.unwrap());
        let retried = events
            .claim_jobs(kind, t + 71_000, 1)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(retried.id, job.id);
        assert_eq!(retried.attempts, 1);
        assert!(events.retry_job(&retried, t, "repeat", true).await.unwrap());
        assert!(!events.replay(&replay, "stale-client").await.unwrap());
        let next = rustflow_storage::ReplayRequest {
            replays: 1,
            ..replay
        };
        assert!(events.replay(&next, "reviewer").await.unwrap());
        let final_job = events
            .claim_jobs(kind, t + 80_000, 1)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert!(events.finish_job(&final_job).await.unwrap());
        assert_eq!(events.queue_depth(kind).await.unwrap().pending, 0);
    }
    let mut req = event.clone();
    req.id = EventId::new();
    let mut retry = req.clone();
    retry.id = EventId::new();
    let (a, b) = tokio::join!(
        events.accept_webhook(&req, "request-1"),
        events.accept_webhook(&retry, "request-1")
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.0, b.0);
    assert_ne!(a.1, b.1);
    retry.payload = json!({"changed":true});
    assert!(matches!(
        events.accept_webhook(&retry, "request-1").await,
        Err(RustflowError::Conflict(_))
    ));
    assert_eq!(events.queue_depth(Lane::Publish).await.unwrap().pending, 1);
    retry.id = EventId::new();
    retry.resource_id = "other-slug".into();
    assert!(events.accept_webhook(&retry, "request-1").await.unwrap().1);
}
