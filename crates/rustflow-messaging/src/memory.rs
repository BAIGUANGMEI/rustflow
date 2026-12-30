//! In-process broadcast [`EventBroker`] for single-binary deployments and tests.

use async_trait::async_trait;
use rustflow_core::{Event, Result};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;
use tokio_stream::wrappers::UnboundedReceiverStream;

use crate::{EventBroker, EventStream};

/// Zero-dependency [`EventBroker`] backed by `tokio::sync::broadcast`.
#[derive(Clone, Debug)]
pub struct InMemoryBroker {
    tx: broadcast::Sender<Event>,
}

impl InMemoryBroker {
    #[must_use]
    pub fn new(channel_capacity: usize) -> Self {
        let (tx, _rx) = broadcast::channel(channel_capacity.max(1));
        Self { tx }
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
        let (out_tx, out_rx) = tokio::sync::mpsc::unbounded_channel();

        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(event) => {
                        if out_tx.send(event).is_err() {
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
        });

        Ok(Box::pin(UnboundedReceiverStream::new(out_rx)))
    }
}
