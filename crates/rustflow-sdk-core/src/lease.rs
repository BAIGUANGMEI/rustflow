//! Background lease renewal guard keeping held concurrency leases alive until explicitly released.

use std::time::Duration;

use rustflow_core::{LeaseId, Result};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::client::RustflowClient;

/// Holds an active concurrency lease and renews it periodically on a background task.
#[derive(Debug)]
pub struct LeaseGuard {
    client: RustflowClient,
    lease_id: LeaseId,
    cancel: CancellationToken,
    handle: Option<JoinHandle<()>>,
    released: bool,
}

impl LeaseGuard {
    /// Spawns a periodic renewal loop renewing at `max(ttl_ms / 2, 50ms)`.
    #[must_use]
    pub fn spawn(client: RustflowClient, lease_id: LeaseId, ttl_ms: i64) -> Self {
        let cancel = CancellationToken::new();
        let renew_ms = u64::try_from((ttl_ms / 2).max(50)).unwrap_or(50);
        let renew_interval = Duration::from_millis(renew_ms);

        let task_client = client.clone();
        let task_cancel = cancel.clone();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = task_cancel.cancelled() => break,
                    () = tokio::time::sleep(renew_interval) => {
                        if let Err(err) = task_client.renew_lease(lease_id, ttl_ms).await {
                            if matches!(
                                err,
                                rustflow_core::RustflowError::Conflict(_)
                                    | rustflow_core::RustflowError::NotFound { .. }
                            ) {
                                tracing::warn!(%lease_id, error = %err, "concurrency lease no longer renewable; stopping renewal loop");
                                break;
                            }
                            tracing::warn!(%lease_id, error = %err, "transient error renewing concurrency lease; will retry");
                        }
                    }
                }
            }
        });

        Self {
            client,
            lease_id,
            cancel,
            handle: Some(handle),
            released: false,
        }
    }

    #[must_use]
    pub const fn lease_id(&self) -> LeaseId {
        self.lease_id
    }

    /// Cancels background renewal and releases the lease on the server.
    pub async fn release(mut self) -> Result<bool> {
        self.released = true;
        self.cancel.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
        self.client.release_lease(self.lease_id).await
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
        if !self.released
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let client = self.client.clone();
            let lease_id = self.lease_id;
            handle.spawn(async move {
                if let Err(err) = client.release_lease(lease_id).await {
                    tracing::debug!(%lease_id, error = %err, "best-effort lease release on drop failed");
                }
            });
        }
    }
}
