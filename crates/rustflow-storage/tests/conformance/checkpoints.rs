use super::*;

pub(super) async fn exercise(db: Arc<dyn StorageBackend>) {
    let repo = db.checkpoints();
    for step in ["part3", "part1", "part2"] {
        repo.save_checkpoint("pages", step, 0, &json!("private"))
            .await
            .unwrap();
    }
    let first = repo.list_checkpoints("pages", None, 2).await.unwrap();
    assert_eq!(
        first.iter().map(|r| r.step.as_str()).collect::<Vec<_>>(),
        ["part1", "part2"]
    );
    assert!(!serde_json::to_string(&first).unwrap().contains("private"));
    let next = repo
        .list_checkpoints("pages", Some(&first[1].step), 2)
        .await
        .unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].step, "part3");
    assert!(
        repo.list_checkpoints("other", None, 2)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(repo.list_checkpoints("pages", Some(".."), 2).await.is_err());
    for limit in [0, 201] {
        assert!(repo.list_checkpoints("pages", None, limit).await.is_err());
    }
    assert!(repo.checkpoint("job-1", "part:1").await.unwrap().is_none());
    for expected in [0, 1] {
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..8 {
            let db = db.clone();
            tasks.spawn(async move {
                db.checkpoints()
                    .save_checkpoint("job-1", "part:1", expected, &json!({"writer":i}))
                    .await
            });
        }
        let mut winner = None;
        while let Some(outcome) = tasks.join_next().await {
            match outcome.unwrap() {
                Ok(saved) => assert!(winner.replace(saved).is_none()),
                Err(RustflowError::Conflict(_)) => (),
                err => panic!("unexpected checkpoint result: {err:?}"),
            }
        }
        let found = repo.checkpoint("job-1", "part:1").await.unwrap().unwrap();
        assert_eq!(found.revision, expected + 1);
        assert_eq!(Some(found), winner);
    }
    assert!(repo.checkpoint("job-2", "part:1").await.unwrap().is_none());
    let null = repo
        .save_checkpoint("job-2", "part:1", 0, &json!(null))
        .await
        .unwrap();
    assert_eq!(
        repo.checkpoint("job-2", "part:1").await.unwrap(),
        Some(null)
    );
    for (id, rev, value) in [
        ("..", 0, json!(1)),
        ("job-1", -1, json!(1)),
        ("job-1", i64::MAX, json!(1)),
        ("job-1", 2, json!("x".repeat(1024 * 1024))),
    ] {
        assert!(matches!(
            repo.save_checkpoint(id, "part:1", rev, &value).await,
            Err(RustflowError::InvalidInput(_))
        ));
    }
    assert_eq!(
        repo.checkpoint("job-1", "part:1")
            .await
            .unwrap()
            .unwrap()
            .revision,
        2
    );
}
