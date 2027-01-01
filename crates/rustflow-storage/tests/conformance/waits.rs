use super::*;
use rustflow_storage::{WaitKind, WaitSpec, WaitStatus};

pub(super) async fn exercise(db: Arc<dyn StorageBackend>) {
    let repo = db.waits();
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
