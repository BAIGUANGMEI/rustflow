//! Small workbench snapshot. Never load job templates, worker metadata, or action payloads.
use rustflow_core::{Pagination, Result, RustflowError, WorkPool, WorkPoolId};
use serde::Serialize;

use crate::StorageBackend;

/// Routing information for selectors that do not need job templates.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkPoolSummary {
    pub id: WorkPoolId,
    pub name: String,
    pub pool_type: String,
    pub paused: bool,
}

impl From<WorkPool> for WorkPoolSummary {
    fn from(pool: WorkPool) -> Self {
        Self {
            id: pool.id,
            name: pool.name,
            pool_type: pool.pool_type,
            paused: pool.paused,
        }
    }
}

/// Counts across the entire backend, independent of the preview page.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Overview {
    pub work_pool_count: i64,
    pub online_worker_count: i64,
    pub enabled_automation_count: i64,
    /// Up to five pools, using the same name ordering as list_work_pools.
    pub work_pools: Vec<WorkPoolHealth>,
}

/// Worker status counts for one work pool, including offline workers in the total.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WorkPoolHealth {
    pub id: WorkPoolId,
    pub name: String,
    pub pool_type: String,
    pub paused: bool,
    pub workers: i64,
    pub online: i64,
    pub draining: i64,
}

// Limit before joining workers. The outer join preserves the totals even when
// there are enabled rules but no pools. Both engines read one statement snapshot.
pub(crate) const QUERY: &str = r#"
    WITH totals AS (
        SELECT (SELECT COUNT(*) FROM work_pools) AS work_pool_count,
               (SELECT COUNT(*) FROM workers WHERE status = 'online') AS online_worker_count,
               (SELECT COUNT(*) FROM automations WHERE enabled) AS enabled_automation_count
    ), preview AS (
        SELECT id, name, pool_type, paused FROM work_pools ORDER BY name LIMIT 5
    ), health AS (
        SELECT p.id, p.name, p.pool_type, p.paused,
               COUNT(w.id) AS workers,
               COUNT(*) FILTER (WHERE w.status = 'online') AS online,
               COUNT(*) FILTER (WHERE w.status = 'draining') AS draining
        FROM preview p LEFT JOIN workers w ON w.work_pool_id = p.id
        GROUP BY p.id, p.name, p.pool_type, p.paused
    )
    SELECT t.*, CAST(h.id AS TEXT) AS id, h.name, h.pool_type, h.paused,
           h.workers, h.online, h.draining
    FROM totals t LEFT JOIN health h ON TRUE
    ORDER BY h.name
"#;

#[derive(sqlx::FromRow)]
pub(crate) struct OverviewRow {
    work_pool_count: i64,
    online_worker_count: i64,
    enabled_automation_count: i64,
    id: Option<String>,
    name: Option<String>,
    pool_type: Option<String>,
    paused: Option<bool>,
    workers: Option<i64>,
    online: Option<i64>,
    draining: Option<i64>,
}

pub(crate) fn from_rows(rows: Vec<OverviewRow>) -> Result<Overview> {
    let missing = || RustflowError::Database("incomplete work pool overview".into());
    let first = rows.first().ok_or_else(missing)?;
    let mut result = Overview {
        work_pool_count: first.work_pool_count,
        online_worker_count: first.online_worker_count,
        enabled_automation_count: first.enabled_automation_count,
        work_pools: Vec::with_capacity(rows.len()),
    };
    for row in rows {
        if let Some(id) = row.id {
            result.work_pools.push(WorkPoolHealth {
                id: id.parse().map_err(|_| missing())?,
                name: row.name.ok_or_else(missing)?,
                pool_type: row.pool_type.ok_or_else(missing)?,
                paused: row.paused.ok_or_else(missing)?,
                workers: row.workers.ok_or_else(missing)?,
                online: row.online.ok_or_else(missing)?,
                draining: row.draining.ok_or_else(missing)?,
            });
        }
    }
    Ok(result)
}

pub(crate) async fn from_repositories(
    storage: &(impl StorageBackend + ?Sized),
) -> Result<Overview> {
    let mut result = Overview {
        enabled_automation_count: storage
            .automations()
            .list_enabled_automations()
            .await?
            .len() as i64,
        ..Overview::default()
    };
    let mut page = Pagination::new(100, 0);
    loop {
        let pools = storage.work_pools().list_work_pool_summaries(page).await?;
        let count = pools.len() as u32;
        result.work_pool_count += i64::from(count);
        for pool in pools {
            let workers = storage.workers().list_workers_by_pool(pool.id).await?;
            let online = workers.iter().filter(|w| w.status == "online").count() as i64;
            result.online_worker_count += online;
            if result.work_pools.len() < 5 {
                result.work_pools.push(WorkPoolHealth {
                    id: pool.id,
                    name: pool.name,
                    pool_type: pool.pool_type,
                    paused: pool.paused,
                    workers: workers.len() as i64,
                    online,
                    draining: workers.iter().filter(|w| w.status == "draining").count() as i64,
                });
            }
        }
        if count < page.limit {
            return Ok(result);
        }
        page.offset = page.offset.checked_add(count).ok_or_else(|| {
            RustflowError::Database("work pool overview exceeds pagination range".into())
        })?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqliteStorage;
    use rustflow_core::{RegisterWorker, UpsertWorkPool, now_utc};

    #[tokio::test]
    async fn portable_overview_counts_workers_beyond_the_first_page() {
        let storage = SqliteStorage::connect_in_memory(5_000, true).await.unwrap();
        for i in 0..101 {
            let pool = storage
                .work_pools()
                .upsert_work_pool(UpsertWorkPool::new(format!("pool-{i:03}"), "process"))
                .await
                .unwrap();
            if i == 100 {
                storage
                    .workers()
                    .register_worker(RegisterWorker::new(pool.id, "worker"), now_utc())
                    .await
                    .unwrap();
            }
        }
        let snapshot = from_repositories(&storage).await.unwrap();
        assert_eq!(snapshot.work_pool_count, 101);
        assert_eq!(snapshot.online_worker_count, 1);
        assert_eq!(snapshot, storage.overview().await.unwrap());
    }
}
