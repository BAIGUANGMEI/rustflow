use super::*;
use rustflow_storage::{WaitKind, WaitSpec, WaitStatus};

pub(super) async fn exercise(db: Arc<dyn StorageBackend>) {
    let repo = db.waits();
    let timer = WaitSpec {
        version: "1".into(),
        kind: WaitKind::Timer,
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
}
