//! Reproduce with `cargo test -p rustflow-storage --test saturated_claim -- --nocapture`.
//! Timing is diagnostic only. Correctness must hold at any machine speed.

use std::time::Instant;

use rustflow_core::{
    ApplyFlowRunState, CreateFlowRun, RunState, UpsertDeployment, UpsertFlow, UpsertWorkPool,
    UpsertWorkQueue, now_utc,
};
use rustflow_storage::{SqliteStorage, StorageBackend};

const CAP: i64 = 1_500;
const SAMPLES: usize = 120;

#[tokio::test]
async fn saturated_queue_and_deployment_resume_when_a_slot_opens() {
    let backend = SqliteStorage::connect_in_memory(5000, true).await.unwrap();
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("check", "claim"))
        .await
        .unwrap();
    let pool = backend
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("load", "process"))
        .await
        .unwrap();
    let now = now_utc();
    let q = backend
        .work_queues()
        .upsert_work_queue(UpsertWorkQueue {
            concurrency_limit: Some(CAP),
            ..UpsertWorkQueue::new(pool.id, "capped")
        })
        .await
        .unwrap();
    let d = backend
        .deployments()
        .upsert_deployment(UpsertDeployment {
            work_pool_id: Some(pool.id),
            work_queue_id: Some(q.id),
            concurrency_limit: Some(CAP),
            ..UpsertDeployment::new(flow.id, "capped")
        })
        .await
        .unwrap();
    let insert = |i, state| {
        let mut cmd = CreateFlowRun::new(flow.id, format!("load-{i}"), state);
        cmd.work_pool_id = Some(pool.id);
        cmd.work_queue_id = Some(q.id);
        cmd.deployment_id = Some(d.id);
        backend.flow_runs().create_flow_run(cmd)
    };
    let first = insert(0, RunState::running()).await.unwrap();
    for i in 1..CAP {
        insert(i, RunState::running()).await.unwrap();
    }
    let waiting = insert(CAP, RunState::scheduled(Some(now))).await.unwrap();
    for n in 0..3 {
        let mut samples = Vec::with_capacity(SAMPLES);
        for _ in 0..SAMPLES {
            let t = Instant::now();
            assert!(
                backend
                    .flow_runs()
                    .claim_pending_flow_runs(pool.id, 1, now)
                    .await
                    .unwrap()
                    .is_empty()
            );
            samples.push(t.elapsed().as_micros());
        }
        samples.sort_unstable();
        eprintln!(
            "sample={n} p50={}us p95={}us",
            samples[SAMPLES / 2],
            samples[SAMPLES * 95 / 100]
        );
    }
    backend
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: first.id,
            expected_version: first.version,
            state: RunState::completed(),
            reason: None,
        })
        .await
        .unwrap();
    let claimed = backend
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 1, now)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, waiting.id);
}
