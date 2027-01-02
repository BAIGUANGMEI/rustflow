//! A GPU is reserved in the same transaction as Scheduled -> Pending.
//! It may only be activated once. Pending claims invalidated before launch are
//! cleaned by a trigger. An active lease survives heartbeats, requeue and archival.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::gpu::GpuDevice;
use rustflow_core::{
    FlowRunId, Result, RustflowError, WorkerId,
    gpu::{GpuRequest, GpuSnapshot, validate_inventory},
};
use serde::Serialize;
use uuid::Uuid;

#[derive(Debug, Clone, Copy)]
pub struct GpuOwner {
    pub run_id: FlowRunId,
    pub worker_id: WorkerId,
    pub session_id: Uuid,
    pub claim_version: i64,
}

#[derive(Debug, Clone, sqlx::FromRow, Serialize)]
pub struct GpuLease {
    pub device_uuid: String,
    pub run_id: String,
    pub worker_id: String,
    pub claim_version: i64,
    pub reserved_at_us: i64,
    pub active: bool,
}

#[async_trait]
pub trait GpuRepo: Send + Sync {
    async fn gpu_leases(&self, worker: WorkerId) -> Result<Vec<GpuLease>>;
    /// Includes boards held by another pool and leases whose devices are no longer reporting.
    async fn pool_gpu_leases(
        &self,
        pool: rustflow_core::WorkPoolId,
        devices: Vec<String>,
    ) -> Result<Vec<GpuLease>>;
    /// One-shot pre-launch gate. A replay returns no devices.
    async fn activate_gpus(&self, owner: GpuOwner) -> Result<Vec<String>>;
    /// Called only after the driver has confirmed exit or non-launch.
    async fn release_gpus(&self, owner: GpuOwner) -> Result<u64>;
}

pub(crate) fn available(
    metadata: &serde_json::Value,
    now: DateTime<Utc>,
) -> Result<Vec<GpuDevice>> {
    let Some(raw) = metadata.get("gpu_inventory") else {
        return Ok(Vec::new());
    };
    let snapshot: GpuSnapshot = serde_json::from_value(raw.clone())
        .map_err(|_| RustflowError::InvalidInput("malformed GPU snapshot".into()))?;
    validate_inventory(&snapshot.devices)?;
    if (now - snapshot.sampled_at).num_seconds().abs() >= 15 {
        return Ok(Vec::new());
    }
    Ok(snapshot.devices)
}

// Identical text keys, integer timestamps and parameter order on both backends.
macro_rules! gpu_repo {
    ($storage:ty,$db:ty,$pool:ident,$held:literal,$visible:literal,$ids:expr) => {
        #[async_trait]
        impl GpuRepo for $storage {
            async fn pool_gpu_leases(&self,pool:rustflow_core::WorkPoolId,devices: Vec<String>)->Result<Vec<GpuLease>>{
                sqlx::query_as($visible)
                    .bind(($ids)(&devices)).bind(pool.to_string())
                    .fetch_all(self.$pool()).await.map_err(db_error)
            }
            async fn gpu_leases(&self, worker: WorkerId) -> Result<Vec<GpuLease>> {
                sqlx::query_as("SELECT device_uuid,run_id,worker_id,claim_version,reserved_at_us,active FROM gpu_leases WHERE worker_id=$1 ORDER BY device_uuid")
                            .bind(worker.to_string()).fetch_all(self.$pool()).await.map_err(db_error)
            }
            async fn activate_gpus(&self, owner: GpuOwner) -> Result<Vec<String>> {
                let mut ids:Vec<String>=sqlx::query_scalar("UPDATE gpu_leases SET active=TRUE WHERE run_id=$1 AND worker_id=$2 AND session_id=$3 AND claim_version=$4 AND NOT active RETURNING device_uuid")
                            .bind(owner.run_id.to_string()).bind(owner.worker_id.to_string()).bind(owner.session_id.to_string()).bind(owner.claim_version)
                            .fetch_all(self.$pool()).await.map_err(db_error)?;
                ids.sort_unstable();
                Ok(ids)
            }
            async fn release_gpus(&self, owner: GpuOwner) -> Result<u64> {
                Ok(sqlx::query("DELETE FROM gpu_leases WHERE run_id=$1 AND worker_id=$2 AND session_id=$3 AND claim_version=$4")
                            .bind(owner.run_id.to_string()).bind(owner.worker_id.to_string()).bind(owner.session_id.to_string()).bind(owner.claim_version)
                            .execute(self.$pool()).await.map_err(db_error)?.rows_affected())
            }
        }
        impl $storage {
            pub(crate) async fn reserve_gpus(
                tx: &mut sqlx::Transaction<'_, $db>,
                owner: GpuOwner,
                request: GpuRequest,
                devices: Vec<GpuDevice>,
                now: DateTime<Utc>,
            ) -> Result<bool> {
                let ids:Vec<_>=devices.iter().map(|d|d.uuid.clone()).collect();
                if ids.len() < request.count as usize {
                    return Ok(false);
                }
                let held: Vec<String> = sqlx::query_scalar($held)
                    .bind(($ids)(&ids))
                    .fetch_all(&mut **tx)
                    .await
                    .map_err(db_error)?;
                let mut selected = rustflow_gpu_scheduler::plan(
                    &devices, &held.into_iter().collect(), &request,
                )?.selected;
                if selected.is_empty() {
                    return Ok(false);
                }
                // Global insertion order avoids deadlocks even if probes disagree on rankings.
                selected.sort_unstable();
                let prior: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM gpu_leases WHERE run_id=$1)",
                )
                .bind(owner.run_id.to_string())
                .fetch_one(&mut **tx)
                .await
                .map_err(db_error)?;
                if prior {
                    return Ok(false);
                }
                for id in selected {
                    let inserted=sqlx::query("INSERT INTO gpu_leases(device_uuid,run_id,worker_id,session_id,claim_version,reserved_at_us) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(device_uuid) DO NOTHING")
                                .bind(id).bind(owner.run_id.to_string()).bind(owner.worker_id.to_string()).bind(owner.session_id.to_string()).bind(owner.claim_version).bind(now.timestamp_micros())
                                .execute(&mut **tx).await.map_err(db_error)?.rows_affected();
                    if inserted == 0 {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }
}
fn db_error(e: sqlx::Error) -> RustflowError {
    RustflowError::Database(e.to_string())
}

gpu_repo!(
    crate::PostgresStorage,
    sqlx::Postgres,
    pool,
    "SELECT device_uuid FROM gpu_leases WHERE device_uuid = ANY($1)",
    "SELECT device_uuid,run_id,worker_id,claim_version,reserved_at_us,active FROM gpu_leases
     WHERE device_uuid = ANY($1) OR worker_id IN (SELECT id::text FROM workers WHERE work_pool_id=$2::text::uuid)
     ORDER BY device_uuid",
    |ids: &Vec<String>| ids.clone()
);
gpu_repo!(
    crate::SqliteStorage,
    sqlx::Sqlite,
    write_pool,
    "SELECT device_uuid FROM gpu_leases WHERE device_uuid IN (SELECT value FROM json_each($1))",
    "SELECT device_uuid,run_id,worker_id,claim_version,reserved_at_us,active FROM gpu_leases
     WHERE device_uuid IN (SELECT value FROM json_each($1)) OR worker_id IN (SELECT id FROM workers WHERE work_pool_id=$2)
     ORDER BY device_uuid",
    |ids: &Vec<String>| serde_json::json!(ids).to_string()
);
