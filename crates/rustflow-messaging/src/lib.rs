//! Pluggable event bus abstraction (`InMemory`, `Redis Streams`, `NATS JetStream`).

pub mod memory;
#[cfg(feature = "nats")]
pub mod nats;
#[cfg(feature = "redis")]
pub mod redis_streams;

use std::fmt::{self, Debug};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::{Stream, StreamExt};
use rustflow_core::RustflowError;
use rustflow_core::{Event, MessagingConfig, Result};

pub use memory::InMemoryBroker;
#[cfg(feature = "nats")]
pub use nats::NatsBroker;
#[cfg(feature = "redis")]
pub use redis_streams::RedisStreamsBroker;

/// Boxed future executed to explicitly acknowledge a delivered event after processing.
pub type AckFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// Closure invoked once consumer processing succeeds.
pub type AckCallback = Box<dyn FnOnce() -> AckFuture + Send>;

/// Domain event paired with an optional post-processing acknowledgement callback.
pub struct EventDelivery {
    pub event: Event,
    ack: Option<AckCallback>,
}

impl fmt::Debug for EventDelivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventDelivery")
            .field("event", &self.event)
            .field("requires_ack", &self.ack.is_some())
            .finish()
    }
}

impl EventDelivery {
    /// Wraps an event that requires no explicit broker acknowledgement.
    #[must_use]
    pub fn auto_acked(event: Event) -> Self {
        Self { event, ack: None }
    }

    /// Wraps an event with an explicit post-processing acknowledgement callback.
    #[must_use]
    pub fn with_ack(event: Event, ack: AckCallback) -> Self {
        Self {
            event,
            ack: Some(ack),
        }
    }

    /// Acknowledges successful processing of this event on the underlying broker.
    pub async fn ack(mut self) -> Result<()> {
        if let Some(cb) = self.ack.take() {
            cb().await
        } else {
            Ok(())
        }
    }
}

/// Boxed stream of domain events delivered by an [`EventBroker`].
pub type EventStream = Pin<Box<dyn Stream<Item = Event> + Send>>;

/// Boxed stream of event deliveries supporting explicit post-processing acknowledgement.
pub type DeliveryStream = Pin<Box<dyn Stream<Item = EventDelivery> + Send>>;

/// Dyn-compatible pub/sub event bus powering automations, gRPC streams, and SSE.
#[async_trait]
pub trait EventBroker: Send + Sync + Debug {
    /// Short broker identifier (`"in_memory"`, `"redis"`, `"nats"`).
    fn broker_name(&self) -> &'static str;

    /// A server may start before its remote live-feed connection is available.
    fn connecting(&self) -> bool {
        false
    }

    /// Publishes an event to all active subscribers.
    async fn publish(&self, event: Event) -> Result<()>;

    /// Subscribes to events published after subscription establishment.
    async fn subscribe(&self) -> Result<EventStream>;

    /// Subscribes using a named competing-consumer group when supported by the broker
    /// so cluster replicas share delivery instead of duplicating every event.
    async fn subscribe_group(&self, _group: &str) -> Result<EventStream> {
        self.subscribe().await
    }

    /// Subscribes using a named competing-consumer group with explicit post-processing ack.
    async fn subscribe_group_ack(&self, group: &str) -> Result<DeliveryStream> {
        let stream = self.subscribe_group(group).await?;
        Ok(Box::pin(stream.map(EventDelivery::auto_acked)))
    }
}

/// Server-only startup policy. The database-backed dispatchers can retain work
/// during an outage. Never substitute a local broker for a configured remote one.
pub async fn open_server_broker(config: &MessagingConfig) -> Result<Arc<dyn EventBroker>> {
    match tokio::time::timeout(std::time::Duration::from_secs(3), open_broker(config)).await {
        Ok(Ok(connected)) => Ok(connected),
        Ok(Err(err @ RustflowError::Config(_))) => Err(err),
        _ => {
            let name = match config {
                MessagingConfig::Redis { .. } => "redis",
                MessagingConfig::Nats { .. } => "nats",
                MessagingConfig::InMemory { .. } => return open_broker(config).await,
            };
            tracing::warn!(
                broker = name,
                "broker unavailable on startup, retaining publications in the database"
            );
            Ok(Arc::new(ConnectingBroker {
                config: config.clone(),
                name,
                broker: tokio::sync::OnceCell::new(),
            }))
        }
    }
}

struct ConnectingBroker {
    config: MessagingConfig,
    name: &'static str,
    broker: tokio::sync::OnceCell<Arc<dyn EventBroker>>,
}

impl Debug for ConnectingBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectingBroker")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl ConnectingBroker {
    async fn connection(&self) -> Result<&Arc<dyn EventBroker>> {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.broker.get_or_try_init(|| open_broker(&self.config)),
        )
        .await
        .map_err(|_| RustflowError::Internal("broker connection timed out".into()))?
    }
}

#[async_trait]
impl EventBroker for ConnectingBroker {
    fn broker_name(&self) -> &'static str {
        self.name
    }
    fn connecting(&self) -> bool {
        self.broker.get().is_none()
    }
    async fn publish(&self, event: Event) -> Result<()> {
        self.connection().await?.publish(event).await
    }
    async fn subscribe(&self) -> Result<EventStream> {
        self.connection().await?.subscribe().await
    }
    async fn subscribe_group(&self, group: &str) -> Result<EventStream> {
        self.connection().await?.subscribe_group(group).await
    }
    async fn subscribe_group_ack(&self, group: &str) -> Result<DeliveryStream> {
        self.connection().await?.subscribe_group_ack(group).await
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

    #[cfg(feature = "redis")]
    #[tokio::test]
    async fn server_startup_defers_outages_but_rejects_bad_config() {
        let redis = |url: String| MessagingConfig::Redis {
            url,
            stream_prefix: "startup-test".into(),
        };
        let bad = open_server_broker(&redis("not-a-redis-url".into())).await;
        assert!(matches!(bad, Err(RustflowError::Config(_))));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let pending = open_server_broker(&redis(format!("redis://:private-example@{addr}/")))
            .await
            .unwrap();
        assert_eq!(pending.broker_name(), "redis");
        assert!(pending.connecting());
        assert!(!format!("{pending:?}").contains("private-example"));
        assert!(pending.publish(sample_event("retry")).await.is_err());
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
