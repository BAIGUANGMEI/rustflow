//! Reproduce a change in queue and deployment limits after the initial lock scan.

use std::time::Duration;

use rustflow_core::{
    CreateFlowRun, RunState, UpsertDeployment, UpsertFlow, UpsertWorkPool, UpsertWorkQueue, now_utc,
};
use rustflow_storage::StorageBackend;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

// Match the advisory domains used by PostgreSQL claims. Hold the same transaction
// locks as a competing claimant without depending on task scheduling or sleeps.
const QUEUE: u64 = 0x5155_4555_0000_0001;
const DEPLOYMENT: u64 = 0x4445_504c_0000_0002;

async fn lock(tx: &mut Transaction<'_, Postgres>, domain: u64, id: Uuid) {
    let (hi, lo) = id.as_u64_pair();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind((domain ^ lo ^ hi.rotate_left(17)) as i64)
        .execute(&mut **tx)
        .await
        .unwrap();
}

pub(super) async fn changing_limits(storage: &dyn StorageBackend, locks: &PgPool) {
    let flow = storage
        .flows()
        .upsert_flow(UpsertFlow::new("pg", "contention"))
        .await
        .unwrap();
    let pool = storage
        .work_pools()
        .upsert_work_pool(UpsertWorkPool::new("contended", "process"))
        .await
        .unwrap();
    let mut gate = UpsertWorkQueue {
        priority: 2,
        concurrency_limit: Some(5),
        ..UpsertWorkQueue::new(pool.id, "gate")
    };
    let gate_id = storage
        .work_queues()
        .upsert_work_queue(gate.clone())
        .await
        .unwrap()
        .id;
    let mut queue = UpsertWorkQueue::new(pool.id, "newly-capped");
    let qid = storage
        .work_queues()
        .upsert_work_queue(queue.clone())
        .await
        .unwrap()
        .id;
    let mut deployment = UpsertDeployment {
        work_pool_id: Some(pool.id),
        ..UpsertDeployment::new(flow.id, "newly-capped")
    };
    let did = storage
        .deployments()
        .upsert_deployment(deployment.clone())
        .await
        .unwrap()
        .id;
    let now = now_utc();

    // Fill an entire 16-row candidate page for each contended resource.
    for (prefix, count, queue_id, deployment_id) in [
        ("queue", 16, Some(qid), None),
        ("gate", 2, Some(gate_id), None),
        ("deployment", 16, None, Some(did)),
        ("fallback", 1, None, None),
    ] {
        for i in 0..count {
            let due = if prefix == "fallback" {
                now
            } else {
                now - chrono::Duration::seconds(1)
            };
            let mut cmd = CreateFlowRun::new(
                flow.id,
                format!("{prefix}-{i}"),
                RunState::scheduled(Some(due)),
            );
            cmd.work_pool_id = Some(pool.id);
            cmd.work_queue_id = queue_id;
            cmd.deployment_id = deployment_id;
            storage.flow_runs().create_flow_run(cmd).await.unwrap();
        }
    }

    let mut barrier = locks.begin().await.unwrap();
    lock(&mut barrier, QUEUE, gate_id.into_uuid()).await;
    let mut competing = locks.begin().await.unwrap();
    lock(&mut competing, QUEUE, qid.into_uuid()).await;
    lock(&mut competing, DEPLOYMENT, did.into_uuid()).await;
    let update_limits = async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype = 'advisory'
                 AND NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
            )
            .fetch_one(&mut *barrier)
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::task::yield_now().await;
        }
        queue.concurrency_limit = Some(1);
        deployment.concurrency_limit = Some(1);
        gate.concurrency_limit = Some(1);
        storage
            .work_queues()
            .upsert_work_queue(queue)
            .await
            .unwrap();
        storage
            .deployments()
            .upsert_deployment(deployment)
            .await
            .unwrap();
        storage.work_queues().upsert_work_queue(gate).await.unwrap();
        barrier.commit().await.unwrap();
    };
    let (claimed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            storage.flow_runs().claim_pending_flow_runs(pool.id, 3, now),
            update_limits,
        )
    })
    .await
    .expect("claims must skip newly contended pages instead of spinning");
    let claimed = claimed.unwrap();
    assert_eq!(
        claimed.len(),
        2,
        "honor the lower cap even after a lock wait"
    );
    assert_eq!(claimed[0].work_queue_id, Some(gate_id));
    assert_eq!(claimed[1].name, "fallback-0");

    competing.commit().await.unwrap();
    let next = storage
        .flow_runs()
        .claim_pending_flow_runs(pool.id, 3, now)
        .await
        .unwrap();
    assert_eq!(
        next.len(),
        2,
        "contention only excludes resources for one claim"
    );
    assert_eq!(next[0].work_queue_id, Some(qid));
    assert_eq!(next[1].deployment_id, Some(did));
}
