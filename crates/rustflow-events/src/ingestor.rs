//! Durable event ingestion persisting to [`StorageBackend`] before publishing to [`EventBroker`].

use futures_util::StreamExt;
use rustflow_core::RustflowError;
use rustflow_storage::{DeliveryJob, EventRepo, Lane};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use rustflow_core::{Event, EventId, Result};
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
        let page = load_events(repo, jobs).await;
        let delivered = futures_util::stream::iter(page)
            .map(|(job, event)| self.publish_one(repo, job, event))
            .buffer_unordered(8)
            .filter_map(std::future::ready)
            .collect::<Vec<_>>()
            .await;
        acknowledge(repo, &delivered).await;
        Ok(n)
    }

    async fn publish_one(
        &self,
        repo: &dyn EventRepo,
        job: DeliveryJob,
        event: Result<Event>,
    ) -> Option<DeliveryJob> {
        let result = match event {
            Err(err) => Err(err),
            Ok(event) => tokio::time::timeout(Duration::from_secs(8), self.broker.publish(event))
                .await
                .unwrap_or_else(|_| Err(RustflowError::Internal("broker timeout".into()))),
        };
        if let Err(err) = result {
            if let Some(hook) = &self.on_publish_failure {
                hook();
            }
            tracing::warn!(event_id=%job.id,attempt=job.attempts,error=%err,"event queued for redelivery");
            if let Err(err) = repo
                .retry_job(
                    &job,
                    retry_at(&job),
                    "broker publication failed",
                    job.attempts >= 64,
                )
                .await
            {
                tracing::warn!(event_id=%job.id,error=%err,"delivery lease will expire");
            }
            None
        } else {
            Some(job)
        }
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

/// Preserve claim order regardless of SELECT order. Fall back to
/// individual reads on decode errors so a bad row cannot poison a page.
pub(crate) async fn load_events(
    repo: &dyn EventRepo,
    jobs: Vec<DeliveryJob>,
) -> Vec<(DeliveryJob, Result<Event>)> {
    if jobs.is_empty() {
        return Vec::new();
    }
    let ids: Vec<EventId> = jobs.iter().filter_map(|job| job.id.parse().ok()).collect();
    let mut bodies = repo.get_events(&ids).await.ok().map(|events| {
        events
            .into_iter()
            .map(|e| (e.id, e))
            .collect::<std::collections::HashMap<_, _>>()
    });
    let mut page = Vec::with_capacity(jobs.len());
    for job in jobs {
        let event = match job.id.parse::<EventId>() {
            Err(_) => Err(RustflowError::Internal("invalid delivery event ID".into())),
            Ok(id) => {
                if let Some(rows) = &mut bodies {
                    rows.remove(&id)
                        .ok_or_else(|| RustflowError::Internal("missing delivery event".into()))
                } else {
                    repo.get_event(id).await
                }
            }
        };
        page.push((job, event));
    }
    page
}

pub(crate) async fn acknowledge(repo: &dyn EventRepo, jobs: &[DeliveryJob]) {
    if jobs.is_empty() {
        return;
    }
    match repo.finish_jobs(jobs).await {
        Err(err) => tracing::warn!(error=%err,count=jobs.len(),"delivery leases will expire"),
        Ok(n) if n != jobs.len() as u64 => tracing::warn!(
            expected = jobs.len(),
            actual = n,
            "delivery claims superseded"
        ),
        Ok(_) => {}
    }
}

pub(crate) fn retry_at(job: &DeliveryJob) -> i64 {
    let base = 500_i64 << (job.attempts - 1).clamp(0, 7);
    let jitter = uuid::Uuid::now_v7().as_u128() % (base as u128 / 2);
    chrono::Utc::now().timestamp_millis() + base + jitter as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustflow_storage::SqliteStorage;

    #[derive(Debug)]
    struct RejectMiddle;
    #[async_trait::async_trait]
    impl EventBroker for RejectMiddle {
        fn broker_name(&self) -> &'static str {
            "test"
        }
        async fn publish(&self, event: Event) -> Result<()> {
            if event.resource_id == "1" {
                return Err(RustflowError::Internal("refused".into()));
            }
            Ok(())
        }
        async fn subscribe(&self) -> Result<rustflow_messaging::EventStream> {
            Ok(Box::pin(futures_util::stream::empty()))
        }
    }

    #[tokio::test]
    async fn ack_only_the_successful_members_of_a_mixed_batch() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
        let ingestor = EventIngestor::new(storage.clone(), Arc::new(RejectMiddle));
        let now = chrono::Utc::now();
        let events: Vec<_> = (0..3)
            .map(|i| Event {
                id: EventId::new(),
                name: "batch".into(),
                resource_kind: "sample".into(),
                resource_id: i.to_string(),
                payload: serde_json::json!({}),
                occurred_at: now,
                received_at: now,
            })
            .collect();
        let rejected = events[1].id;
        ingestor.ingest_batch(events).await.unwrap();
        assert_eq!(ingestor.dispatch_batch().await.unwrap(), 3);
        let repo = storage.events();
        assert_eq!(repo.queue_depth(Lane::Publish).await.unwrap().pending, 1);
        assert_eq!(repo.queue_depth(Lane::Evaluate).await.unwrap().pending, 3);
        let jobs = repo
            .claim_jobs(Lane::Publish, now.timestamp_millis() + 30000, 32)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].id, rejected.to_string());
        assert_eq!(jobs[0].attempts, 2);
    }
}
