//! Pluggable event bus abstraction (`InMemory`, `Redis Streams`, `NATS JetStream`).

pub mod memory;
#[cfg(feature = "nats")]
pub mod nats;
#[cfg(feature = "redis")]
pub mod redis_streams;

use std::fmt::Debug;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::Stream;
#[cfg(not(all(feature = "redis", feature = "nats")))]
use rustflow_core::RustflowError;
use rustflow_core::{Event, MessagingConfig, Result};

pub use memory::InMemoryBroker;
#[cfg(feature = "nats")]
pub use nats::NatsBroker;
#[cfg(feature = "redis")]
pub use redis_streams::RedisStreamsBroker;

/// Boxed stream of domain events delivered by an [`EventBroker`].
pub type EventStream = Pin<Box<dyn Stream<Item = Event> + Send>>;

/// Dyn-compatible pub/sub event bus powering automations, gRPC streams, and SSE.
#[async_trait]
pub trait EventBroker: Send + Sync + Debug {
    /// Short broker identifier (`"in_memory"`, `"redis"`, `"nats"`).
    fn broker_name(&self) -> &'static str;

    /// Publishes an event to all active subscribers.
    async fn publish(&self, event: Event) -> Result<()>;

    /// Subscribes to events published after subscription establishment.
    async fn subscribe(&self) -> Result<EventStream>;

    /// Subscribes using a named competing-consumer group when supported by the broker
    /// so cluster replicas share delivery instead of duplicating every event.
    async fn subscribe_group(&self, _group: &str) -> Result<EventStream> {
        self.subscribe().await
    }
}

/// Instantiates the configured [`EventBroker`] implementation.
pub async fn open_broker(config: &MessagingConfig) -> Result<Arc<dyn EventBroker>> {
    match config {
        MessagingConfig::InMemory { channel_capacity } => {
            Ok(Arc::new(InMemoryBroker::new(*channel_capacity)))
        }
        MessagingConfig::Redis { url, stream_prefix } => {
            #[cfg(feature = "redis")]
            {
                let broker = RedisStreamsBroker::connect(url, stream_prefix).await?;
                Ok(Arc::new(broker))
            }
            #[cfg(not(feature = "redis"))]
            {
                let _ = (url, stream_prefix);
                Err(RustflowError::Config(
                    "redis messaging backend requires the `redis` feature on rustflow-messaging"
                        .to_string(),
                ))
            }
        }
        MessagingConfig::Nats { url, stream_name } => {
            #[cfg(feature = "nats")]
            {
                let broker = NatsBroker::connect(url, stream_name).await?;
                Ok(Arc::new(broker))
            }
            #[cfg(not(feature = "nats"))]
            {
                let _ = (url, stream_name);
                Err(RustflowError::Config(
                    "nats messaging backend requires the `nats` feature on rustflow-messaging"
                        .to_string(),
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustflow_core::{EventId, now_utc};
    use serde_json::json;
    use tokio_stream::StreamExt;

    fn sample_event(name: &str) -> Event {
        let now = now_utc();
        Event {
            id: EventId::new(),
            name: name.to_string(),
            resource_id: "res-1".to_string(),
            resource_kind: "flow_run".to_string(),
            payload: json!({ "ok": true }),
            occurred_at: now,
            received_at: now,
        }
    }

    #[tokio::test]
    async fn open_broker_creates_in_memory_and_fans_out() {
        let broker = open_broker(&MessagingConfig::InMemory {
            channel_capacity: 16,
        })
        .await
        .expect("open in-memory broker");
        assert_eq!(broker.broker_name(), "in_memory");

        // Publishing with zero subscribers succeeds cleanly.
        broker
            .publish(sample_event("before.sub"))
            .await
            .expect("publish without subscribers");

        let mut s1 = broker.subscribe().await.expect("sub 1");
        let mut s2 = broker.subscribe().await.expect("sub 2");

        let ev = sample_event("rustflow.flow-run.completed");
        broker.publish(ev.clone()).await.expect("publish event");

        assert_eq!(s1.next().await, Some(ev.clone()));
        assert_eq!(s2.next().await, Some(ev));
    }
}
