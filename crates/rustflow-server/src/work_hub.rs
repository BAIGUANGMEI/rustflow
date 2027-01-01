//! In-memory wake-up hub notifying `StreamWork` subscribers immediately when work becomes ready.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use rustflow_core::WorkPoolId;
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;

#[derive(Debug, Default)]
pub(crate) struct PoolWakeup {
    pub notify: Arc<Notify>,
    last: Mutex<Option<(Instant, bool)>>,
}

impl PoolWakeup {
    /// Only coalesce timer polls. Never cache a claim result: capacity and
    /// session validity differ between workers even for the same pool.
    pub(crate) async fn due(
        &self,
        storage: &dyn rustflow_storage::StorageBackend,
        pool: WorkPoolId,
    ) -> bool {
        let mut cached = self.last.lock().await;
        if let Some((checked, due)) = *cached
            && checked.elapsed() < Duration::from_millis(75)
        {
            return due;
        }
        let checked = Instant::now();
        match storage
            .pool_has_due_work(pool, rustflow_core::now_utc())
            .await
        {
            Ok(due) => {
                *cached = Some((checked, due));
                due
            }
            // Let the authoritative claim path handle transient database errors.
            Err(_) => true,
        }
    }
}

/// Per-work-pool notification hub powering Hybrid Push+Pull dispatch.
#[derive(Debug, Default)]
pub struct WorkNotifyHub {
    pools: RwLock<HashMap<WorkPoolId, Arc<PoolWakeup>>>,
}

impl WorkNotifyHub {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the shared [`Notify`] handle for `pool_id`.
    pub fn notifier(&self, pool_id: WorkPoolId) -> Arc<Notify> {
        self.wakeup(pool_id).notify.clone()
    }

    pub(crate) fn wakeup(&self, pool_id: WorkPoolId) -> Arc<PoolWakeup> {
        {
            let guard = self.pools.read().unwrap_or_else(|e| e.into_inner());
            if let Some(wakeup) = guard.get(&pool_id) {
                return wakeup.clone();
            }
        }
        let mut guard = self.pools.write().unwrap_or_else(|e| e.into_inner());
        guard.entry(pool_id).or_default().clone()
    }

    /// Wakes waiting workers subscribed to `pool_id`.
    pub fn notify_pool(&self, pool_id: WorkPoolId) {
        let guard = self.pools.read().unwrap_or_else(|e| e.into_inner());
        if let Some(wakeup) = guard.get(&pool_id) {
            wakeup.notify.notify_waiters();
        }
    }
}
