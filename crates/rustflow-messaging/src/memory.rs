//! In-process broadcast [`EventBroker`] for single-binary deployments and tests.

use async_trait::async_trait;
use rustflow_core::{Event, Result};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;
use tokio_stream::wrappers::ReceiverStream;

use crate::{EventBroker, EventStream};

/// Zero-dependency [`EventBroker`] backed by `tokio::sync::broadcast`.
#[derive(Clone, Debug)]
pub struct InMemoryBroker {
    tx: broadcast::Sender<Event>,
    capacity: usize,
}

impl InMemoryBroker {
    #[must_use]
    pub fn new(channel_capacity: usize) -> Self {
        let capacity = channel_capacity.max(1);
        let (tx, _rx) = broadcast::channel(capacity);
        Self { tx, capacity }
    }

    #[cfg(test)]
    fn receiver_count(&self) -> usize {
        self.tx.receiver_count()
    }
}

#[async_trait]
impl EventBroker for InMemoryBroker {
    fn broker_name(&self) -> &'static str {
        "in_memory"
    }

    async fn publish(&self, event: Event) -> Result<()> {
        // Having zero active subscribers is normal and not an error.
        let _ = self.tx.send(event);
        Ok(())
    }

    async fn subscribe(&self) -> Result<EventStream> {
        let mut rx = self.tx.subscribe();
        let (out_tx, out_rx) = tokio::sync::mpsc::channel(self.capacity);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = out_tx.closed() => break,
                    res = rx.recv() => {
                        match res {
                            Ok(event) => {
                                if out_tx.send(event).await.is_err() {
                                    break;
                                }
                            }
                            Err(RecvError::Lagged(skipped)) => {
                                tracing::warn!(
                                    skipped,
                                    "in-memory event subscriber lagged behind broadcast buffer"
                                );
                            }
                            Err(RecvError::Closed) => break,
                        }
                    }
                }
            }
        });

        Ok(Box::pin(ReceiverStream::new(out_rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn dropped_subscriber_exits_forwarding_task() {
        let broker = InMemoryBroker::new(16);
        let sub = broker.subscribe().await.expect("subscribe");
        assert_eq!(broker.receiver_count(), 1);

        drop(sub);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(broker.receiver_count(), 0);
    }
}
