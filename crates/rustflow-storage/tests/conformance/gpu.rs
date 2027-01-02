use super::*;
use rustflow_core::gpu::{GpuDevice, GpuRequest};
use rustflow_storage::GpuOwner;

pub(super) async fn leases(backend: Arc<dyn StorageBackend>) {
    let flow = backend
        .flows()
        .upsert_flow(UpsertFlow::new("gpu", "job"))
        .await
        .unwrap();
    let mut setup = UpsertWorkPool::new("gpu-claims", "process");
    for bad in [
        json!(null),
        json!({"count":0}),
        json!({"count":129}),
        json!({"count":1,"typo":true}),
    ] {
        setup.base_job_template = json!({"gpu":bad});
        assert!(setup.validate().is_err());
    }
    setup.base_job_template = json!({"gpu":{"count":2}});
    let profile = GpuRequest::from_template(&setup.base_job_template).unwrap();
    let pool = backend.work_pools().upsert_work_pool(setup).await.unwrap();
    let now = now_utc();
    let workers = backend.workers();
    let runs = backend.flow_runs();
    let devices: Vec<_> = (0..2)
        .map(|_| GpuDevice {
            uuid: format!("GPU-{}", Uuid::now_v7()),
            name: "test".into(),
            total_bytes: 1024,
            free_bytes: 500,
            utilization_pct: Some(0),
            temperature_c: None,
            power_mw: None,
        })
        .collect();
    let mut claims = Vec::new();
    for name in ["alpha", "bravo"] {
        let worker = workers
            .register_worker(RegisterWorker::new(pool.id, name), now)
            .await
            .unwrap();
        workers
            .heartbeat_with_inventory(worker.id, worker.session_id, "online", now, Some(&devices))
            .await
            .unwrap();
        let mut create = CreateFlowRun::new(flow.id, name, RunState::scheduled(Some(now)));
        create.work_pool_id = Some(pool.id);
        runs.create_flow_run(create).await.unwrap();
        claims.push(WorkClaim {
            work_pool_id: pool.id,
            worker_id: Some(worker.id),
            session_id: worker.session_id,
            limit: 1,
            max_active: None,
            deployment_id: None,
        });
    }
    assert!(runs.claim_work(claims[0], now).await.unwrap().is_empty());
    assert!(
        runs.claim_native_work(claims[0], now + Duration::seconds(16), profile.clone())
            .await
            .unwrap()
            .is_empty()
    );
    let (a, b) = tokio::join!(
        runs.claim_native_work(claims[0], now, profile.clone()),
        runs.claim_native_work(claims[1], now, profile.clone())
    );
    let mut won = a.unwrap();
    won.extend(b.unwrap());
    assert_eq!(won.len(), 1);
    let run = &won[0];
    let owner = GpuOwner {
        worker_id: run.worker_id.unwrap(),
        session_id: run.worker_session_id.unwrap(),
        run_id: run.id,
        claim_version: run.version,
    };
    assert_eq!(
        workers
            .pool_gpu_leases(pool.id, vec![])
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        workers
            .pool_gpu_leases(WorkPoolId::new(), vec![devices[0].uuid.clone()])
            .await
            .unwrap()
            .len(),
        1
    );
    let stale = GpuOwner {
        claim_version: run.version - 1,
        ..owner
    };
    assert_eq!(workers.gpu_leases(owner.worker_id).await.unwrap().len(), 2);
    assert!(workers.activate_gpus(stale).await.unwrap().is_empty());
    assert_eq!(workers.activate_gpus(owner).await.unwrap().len(), 2);
    assert!(workers.activate_gpus(owner).await.unwrap().is_empty());
    runs.apply_flow_run_state(ApplyFlowRunState {
        flow_run_id: run.id,
        expected_version: run.version,
        state: RunState::running(),
        reason: None,
    })
    .await
    .unwrap();
    assert!(
        workers
            .reconcile_gpus(run.id, run.version, "still running")
            .await
            .is_err()
    );
    assert_eq!(workers.release_gpus(stale).await.unwrap(), 0);
    assert!(
        runs.claim_native_work(claims[0], now, profile.clone())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(workers.release_gpus(owner).await.unwrap(), 2);
    assert_eq!(workers.release_gpus(owner).await.unwrap(), 0);
    let next = runs
        .claim_native_work(claims[0], now, profile.clone())
        .await
        .unwrap()
        .pop()
        .unwrap();
    // Invalidation before the launch handshake drops the entire reservation.
    runs.apply_flow_run_state(ApplyFlowRunState {
        flow_run_id: next.id,
        expected_version: next.version,
        state: RunState::scheduled(Some(now)),
        reason: Some("undelivered".into()),
    })
    .await
    .unwrap();
    assert!(
        workers
            .gpu_leases(next.worker_id.unwrap())
            .await
            .unwrap()
            .is_empty()
    );

    let retry = runs
        .claim_native_work(claims[0], now, profile)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let second = GpuOwner {
        worker_id: retry.worker_id.unwrap(),
        session_id: retry.worker_session_id.unwrap(),
        run_id: retry.id,
        claim_version: retry.version,
    };
    assert_eq!(workers.activate_gpus(second).await.unwrap().len(), 2);
    runs.apply_flow_run_state(ApplyFlowRunState {
        flow_run_id: retry.id,
        expected_version: retry.version,
        state: RunState::scheduled(Some(now)),
        reason: Some("owner lost".into()),
    })
    .await
    .unwrap();
    assert!(
        workers
            .reconcile_gpus(retry.id, retry.version, "live worker")
            .await
            .is_err()
    );
    workers
        .register_worker(RegisterWorker::new(pool.id, "alpha"), now)
        .await
        .unwrap();
    assert!(
        workers
            .reconcile_gpus(retry.id, next.version, "old version")
            .await
            .is_err()
    );
    assert_eq!(workers.run_gpu_leases(retry.id).await.unwrap().len(), 2);
    assert_eq!(
        workers
            .reconcile_gpus(retry.id, retry.version, "exit verified")
            .await
            .unwrap(),
        2
    );
    assert!(workers.run_gpu_leases(retry.id).await.unwrap().is_empty());
    let audits = backend
        .governance()
        .list_audit_logs(
            &rustflow_core::AuditLogFilter {
                actor: Some("local-db".into()),
                method: Some("CLI".into()),
                ..Default::default()
            },
            Pagination::new(10, 0),
        )
        .await
        .unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].resource_id, Some(retry.id.to_string()));
    assert_eq!(audits[0].path, "db/reconcile-gpu");
    let details: serde_json::Value =
        serde_json::from_str(audits[0].detail.as_deref().unwrap()).unwrap();
    assert_eq!(details["claim_version"], retry.version);
    assert_eq!(details["reason"], "exit verified");
    assert_eq!(details["devices"].as_array().unwrap().len(), 2);
}
