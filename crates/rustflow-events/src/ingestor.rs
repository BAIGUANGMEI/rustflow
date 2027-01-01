//! Durable event ingestion persisting to [`StorageBackend`] before publishing to [`EventBroker`].

use futures_util::StreamExt;
use rustflow_core::RustflowError;
use rustflow_storage::{DeliveryJob, Lane};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use rustflow_core::{Event, Result};
use rustflow_messaging::EventBroker;
use rustflow_storage::StorageBackend;

/// Persists incoming domain events and fans them out to the configured [`EventBroker`].
#[derive(Clone)]
pub struct EventIngestor {
    storage: Arc<dyn StorageBackend>,
    broker: Arc<dyn EventBroker>,
    on_publish_failure: Option<Arc<dyn Fn() + Send + Sync>>,
    wake: Arc<tokio::sync::Notify>,
    on_ingested: Option<Arc<dyn Fn(u64) + Send + Sync>>,
}

impl fmt::Debug for EventIngestor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventIngestor")
            .field("storage", &self.storage.backend_name())
            .field("broker", &self.broker.broker_name())
            .finish()
    }
}

impl EventIngestor {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>, broker: Arc<dyn EventBroker>) -> Self {
        Self {
            storage,
            broker,
            wake: Arc::default(),
            on_ingested: None,
            on_publish_failure: None,
        }
    }

    #[must_use]
    pub fn with_ingested_hook(mut self, hook: Arc<dyn Fn(u64) + Send + Sync>) -> Self {
        self.on_ingested = Some(hook);
        self
    }

    #[must_use]
    pub fn with_failure_hook(mut self, hook: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.on_publish_failure = Some(hook);
        self
    }

    #[must_use]
    pub fn broker(&self) -> &Arc<dyn EventBroker> {
        &self.broker
    }

    pub async fn webhook(&self, event: Event, key: Option<&str>) -> Result<Event> {
        let Some(key) = key else {
            return self.ingest(event).await;
        };
        let (saved, inserted) = self.storage.events().accept_webhook(&event, key).await?;
        if inserted {
            if let Some(hook) = &self.on_ingested {
                hook(1);
            }
            self.wake.notify_one();
        }
        Ok(saved)
    }

    /// Persists a single event and schedules delivery.
    pub async fn ingest(&self, event: Event) -> Result<Event> {
        let _ = self.ingest_batch(vec![event.clone()]).await?;
        Ok(event)
    }

    /// Persists a batch and its delivery records in the same transaction.
    pub async fn ingest_batch(&self, events: Vec<Event>) -> Result<u64> {
        if events.is_empty() {
            return Ok(0);
        }

        let accepted = self.storage.events().insert_events_batch(&events).await?;
        if let Some(ref hook) = self.on_ingested {
            hook(accepted);
        }

        self.wake.notify_one();
        Ok(accepted)
    }

    /// Publish a bounded batch. Broker I/O never holds a transaction open.
    pub async fn dispatch_batch(&self) -> Result<usize> {
        let repo = self.storage.events();
        let jobs = repo
            .claim_jobs(Lane::Publish, chrono::Utc::now().timestamp_millis(), 32)
            .await?;
        let n = jobs.len();
        futures_util::stream::iter(jobs).for_each_concurrent(8,|job| async move {
            let result = async {
                let event=repo.get_event(job.id.parse().map_err(|_| RustflowError::Internal("invalid delivery event ID".into()))?).await?;
                tokio::time::timeout(Duration::from_secs(8),self.broker.publish(event))
                    .await.map_err(|_|RustflowError::Internal("broker timeout".into()))?
            }.await;
            let saved=match result {
                Ok(())=>repo.finish_job(&job).await,
                Err(err)=>{
                    if let Some(hook)=&self.on_publish_failure { hook(); }
                    tracing::warn!(event_id=%job.id,attempt=job.attempts,error=%err,"event queued for redelivery");
                    repo.retry_job(&job,retry_at(&job),"broker publication failed",job.attempts>=64).await
                }
            };
            if let Err(err)=saved {
                tracing::warn!(event_id=%job.id,error=%err,"delivery lease will expire");
            }
        }).await;
        Ok(n)
    }

    pub async fn run_dispatcher(self: Arc<Self>, shutdown: CancellationToken) {
        while !shutdown.is_cancelled() {
            match self.dispatch_batch().await {
                Ok(32) => continue,
                Ok(_) => {}
                Err(err) => tracing::warn!(error=%err,"outbox scan failed"),
            }
            tokio::select! {
                ()=shutdown.cancelled()=>break,
                ()=self.wake.notified()=>{},
                ()=tokio::time::sleep(Duration::from_millis(200))=>{},
            }
        }
    }
}

pub(crate) fn retry_at(job: &DeliveryJob) -> i64 {
    let base = 500_i64 << (job.attempts - 1).clamp(0, 7);
    let jitter = uuid::Uuid::now_v7().as_u128() % (base as u128 / 2);
    chrono::Utc::now().timestamp_millis() + base + jitter as i64
}
