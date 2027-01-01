use super::*;
use rustflow_storage::{WaitKind, WaitSpec, WaitStatus};

pub(super) async fn exercise(db: Arc<dyn StorageBackend>) {
    let repo = db.waits();
    assert_eq!(repo.wait_summary().await.unwrap(), Default::default());
    let timer = WaitSpec {
        version: "1".into(),
        kind: WaitKind::Timer,
        prompt: None,
        timeout_ms: Some(60_000),
    };
    let saved = repo.register_wait("clock", "delay", &timer).await.unwrap();
    let again = repo.register_wait("clock", "delay", &timer).await.unwrap();
    assert_eq!(saved.created_ms, again.created_ms);
    assert_eq!(saved.deadline_ms, Some(again.created_ms + 60_000));
    assert_eq!(again.status, WaitStatus::Waiting);
    let immediate = WaitSpec {
        timeout_ms: Some(0),
        ..timer.clone()
    };
    assert!(matches!(
        repo.register_wait("clock", "delay", &immediate).await,
        Err(RustflowError::Conflict(_))
    ));
    assert_eq!(
        repo.register_wait("clock", "now", &immediate)
            .await
            .unwrap()
            .status,
        WaitStatus::Elapsed
    );
    for timeout in [None, Some(-1), Some(i64::MAX)] {
        let bad = WaitSpec {
            timeout_ms: timeout,
            ..timer.clone()
        };
        assert!(repo.register_wait("clock", "bad", &bad).await.is_err());
    }
    assert!(repo.get_wait("clock", "missing").await.is_err());
    let stats = repo.wait_summary().await.unwrap();
    assert_eq!((stats.timers, stats.signals, stats.approvals), (1, 0, 0));
    signals(db).await;
}

async fn signals(db: Arc<dyn StorageBackend>) {
    use rustflow_storage::WaitOutcome;
    let waits = db.waits();
    let spec = WaitSpec {
        version: "1".into(),
        kind: WaitKind::Signal,
        prompt: None,
        timeout_ms: None,
    };
    let issued = WaitOutcome {
        status: WaitStatus::Signalled,
        actor: "operator".into(),
        request_id: "one".into(),
        recorded_ms: None,
        value: json!({"data":null}),
    };
    waits.register_wait("inbox", "gate", &spec).await.unwrap();
    assert!(
        waits
            .finish_wait("inbox", "gate", "other", &issued)
            .await
            .is_err()
    );
    for _ in 0..2 {
        let saved = waits
            .finish_wait("inbox", "gate", "1", &issued)
            .await
            .unwrap();
        assert_eq!(saved.outcome.as_ref(), Some(&issued));
    }
    let changed = WaitOutcome {
        value: json!("different"),
        ..issued.clone()
    };
    assert!(
        waits
            .finish_wait("inbox", "gate", "1", &changed)
            .await
            .is_err()
    );
    let expired = WaitSpec {
        timeout_ms: Some(0),
        ..spec.clone()
    };
    waits
        .register_wait("inbox", "late", &expired)
        .await
        .unwrap();
    assert!(
        waits
            .finish_wait("inbox", "late", "1", &issued)
            .await
            .is_err()
    );
    assert_eq!(
        waits.get_wait("inbox", "late").await.unwrap().status,
        WaitStatus::TimedOut
    );
    waits.register_wait("inbox", "race", &spec).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..8 {
        let db = db.clone();
        let attempt = WaitOutcome {
            request_id: format!("send-{i}"),
            ..issued.clone()
        };
        tasks.spawn(async move { db.waits().finish_wait("inbox", "race", "1", &attempt).await });
    }
    let mut successes = 0;
    while let Some(next) = tasks.join_next().await {
        match next.unwrap() {
            Ok(_) => successes += 1,
            Err(RustflowError::Conflict(_)) => (),
            other => panic!("unexpected result: {other:?}"),
        }
    }
    assert_eq!(successes, 1);
}

pub(super) async fn wake_pages(db: &dyn StorageBackend) {
    let flow = db
        .flows()
        .upsert_flow(UpsertFlow::new("wake", "pages"))
        .await
        .unwrap();
    let pool = db
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("wake-pages", "process"))
        .await
        .unwrap();
    let mut expected = Vec::new();
    for paused in [false, true] {
        let dep = db
            .deployments()
            .upsert_deployment(UpsertDeployment {
                work_pool_id: Some(pool.id),
                paused,
                ..UpsertDeployment::new(flow.id, format!("gate-{paused}"))
            })
            .await
            .unwrap();
        for i in 0..6 {
            let mut state = RunState::new(StateType::Paused);
            state.details = json!({"rustflow_wait": if i==5 {"delay"} else {"now"}});
            let mut cmd = CreateFlowRun::new(flow.id, format!("gate-{paused}-{i}"), state);
            cmd.parameters = json!({"execution_id":"clock"});
            cmd.work_pool_id = Some(pool.id);
            cmd.deployment_id = Some(dep.id);
            let run = db.flow_runs().create_flow_run(cmd).await.unwrap();
            if !paused && i != 5 {
                expected.push((run.id, run.version));
            }
        }
    }
    let stats = db.waits().wait_summary().await.unwrap();
    assert_eq!((stats.ready_runs, stats.blocked_runs), (5, 5));
    assert_eq!((stats.timers, stats.signals, stats.approvals), (1, 0, 0));
    expected.sort_unstable();
    let waits = db.waits();
    assert_eq!(waits.ready_wait_runs().await.unwrap(), expected);
    assert!(waits.ready_wait_runs_after(None, 0).await.is_err());
    assert!(waits.ready_wait_runs_after(None, 513).await.is_err());
    let mut after = None;
    // Leave the entire first page paused, as if every transition failed.
    for chunk in expected.chunks(2) {
        let page = waits.ready_wait_runs_after(after, 2).await.unwrap();
        assert_eq!(page, chunk);
        after = page.last().map(|r| r.0);
    }
    assert!(
        waits
            .ready_wait_runs_after(after, 2)
            .await
            .unwrap()
            .is_empty()
    );
    let (id, version) = expected.remove(0);
    let apply = |state| ApplyFlowRunState {
        flow_run_id: id,
        expected_version: version,
        state,
        reason: None,
    };
    db.flow_runs()
        .apply_flow_run_state(apply(RunState::cancelled()))
        .await
        .unwrap();
    assert!(matches!(
        db.flow_runs()
            .apply_flow_run_state(apply(RunState::scheduled(None)))
            .await,
        Err(RustflowError::VersionMismatch { .. })
    ));
    assert_eq!(waits.ready_wait_runs().await.unwrap(), expected);
}
