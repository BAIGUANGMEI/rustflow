//! Durable event ingestion persisting to [`StorageBackend`] before publishing to [`EventBroker`].

use std::fmt;
use std::sync::Arc;

use rustflow_core::{Event, Result};
use rustflow_messaging::EventBroker;
use rustflow_storage::StorageBackend;

/// Persists incoming domain events and fans them out to the configured [`EventBroker`].
#[derive(Clone)]
pub struct EventIngestor {
    storage: Arc<dyn StorageBackend>,
    broker: Arc<dyn EventBroker>,
    on_publish_failure: Option<Arc<dyn Fn() + Send + Sync>>,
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

    /// Persists a single event and publishes it to the broker.
    pub async fn ingest(&self, event: Event) -> Result<Event> {
        let _ = self.ingest_batch(vec![event.clone()]).await?;
        Ok(event)
    }

    /// Persists a batch of events in a single transaction, then publishes each to the broker.
    pub async fn ingest_batch(&self, events: Vec<Event>) -> Result<u64> {
        if events.is_empty() {
            return Ok(0);
        }

        let accepted = self.storage.events().insert_events_batch(&events).await?;
        if let Some(ref hook) = self.on_ingested {
            hook(accepted);
        }

        for event in events {
            let event_id = event.id;
            if let Err(err) = self.broker.publish(event).await {
                if let Some(hook) = &self.on_publish_failure {
                    hook();
                }
                tracing::warn!(%event_id, error = %err, "event persisted but failed to publish to broker");
            }
        }

        Ok(accepted)
    }
}
