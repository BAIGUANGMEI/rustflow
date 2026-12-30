//! In-memory wake-up hub notifying `StreamWork` subscribers immediately when work becomes ready.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use rustflow_core::WorkPoolId;
use tokio::sync::Notify;

/// Per-work-pool notification hub powering Hybrid Push+Pull dispatch.
#[derive(Debug, Default)]
pub struct WorkNotifyHub {
    pools: RwLock<HashMap<WorkPoolId, Arc<Notify>>>,
}

impl WorkNotifyHub {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the shared [`Notify`] handle for `pool_id`.
    pub fn notifier(&self, pool_id: WorkPoolId) -> Arc<Notify> {
        {
            let guard = self.pools.read().unwrap_or_else(|e| e.into_inner());
            if let Some(notify) = guard.get(&pool_id) {
                return notify.clone();
            }
        }
        let mut guard = self.pools.write().unwrap_or_else(|e| e.into_inner());
        guard
            .entry(pool_id)
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    /// Wakes waiting workers subscribed to `pool_id`.
    pub fn notify_pool(&self, pool_id: WorkPoolId) {
        let guard = self.pools.read().unwrap_or_else(|e| e.into_inner());
        if let Some(notify) = guard.get(&pool_id) {
            notify.notify_waiters();
        }
    }
}
