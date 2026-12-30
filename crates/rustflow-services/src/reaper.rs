//! Background reaper reclaiming expired concurrency leases and marking stale workers offline.

use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use rustflow_core::{Result, now_utc};
use rustflow_storage::StorageBackend;
use tokio_util::sync::CancellationToken;

/// Timing configuration for [`LeaseReaperService`].
#[derive(Copy, Clone, Debug)]
pub struct ReaperConfig {
    pub interval: StdDuration,
    pub worker_stale_after: Duration,
}

impl Default for ReaperConfig {
    fn default() -> Self {
        Self {
            interval: StdDuration::from_secs(5),
            worker_stale_after: Duration::seconds(60),
        }
    }
}

/// Metrics returned by a single reaper sweep.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ReaperTickSummary {
    pub reaped_leases: u64,
    pub released_slots: i64,
    pub workers_marked_offline: u64,
}

/// Periodically reclaims expired TTL leases and detects offline workers.
#[derive(Clone, Debug)]
pub struct LeaseReaperService {
    storage: Arc<dyn StorageBackend>,
    config: ReaperConfig,
}

impl LeaseReaperService {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>, config: ReaperConfig) -> Self {
        Self { storage, config }
    }

    /// Executes one synchronous sweep at `now`.
    pub async fn tick(&self, now: DateTime<Utc>) -> Result<ReaperTickSummary> {
        let lease_summary = self.storage.leases().reap_expired_leases(now).await?;
        let worker_cutoff = now - self.config.worker_stale_after;
        let workers_marked_offline = self
            .storage
            .workers()
            .mark_stale_workers_offline(worker_cutoff)
            .await?;

        Ok(ReaperTickSummary {
            reaped_leases: lease_summary.reaped_leases,
            released_slots: lease_summary.released_slots,
            workers_marked_offline,
        })
    }

    /// Runs the reaper loop until `shutdown` is cancelled.
    pub async fn run(self, shutdown: CancellationToken) {
        let mut ticker = tokio::time::interval(self.config.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                () = shutdown.cancelled() => {
                    tracing::info!("lease reaper service stopped");
                    break;
                }
                _ = ticker.tick() => {
                    match self.tick(now_utc()).await {
                        Ok(summary) if summary.reaped_leases > 0 || summary.workers_marked_offline > 0 => {
                            tracing::info!(?summary, "reaper sweep reclaimed stale resources");
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::error!(error = %err, "lease reaper tick failed");
                        }
                    }
                }
            }
        }
    }
}
