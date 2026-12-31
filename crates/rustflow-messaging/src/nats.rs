//! NATS JetStream [`EventBroker`] adapter (feature-gated behind `nats`).

use std::fmt;

use async_nats::jetstream;
use async_trait::async_trait;
use futures_util::StreamExt;
use rustflow_core::{Event, Result, RustflowError};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::{EventBroker, EventStream};

const SUBSCRIBER_BUFFER: usize = 256;
const STREAM_MAX_MESSAGES: i64 = 100_000;
const STREAM_MAX_AGE_SECS: u64 = 7 * 24 * 3600;

fn sanitize_subject_suffix(name: &str) -> String {
    let cleaned = name
        .split('.')
        .map(|seg| {
            seg.chars()
                .map(|c| {
                    if c.is_whitespace() || c == '*' || c == '>' {
                        '_'
                    } else {
                        c
                    }
                })
                .collect::<String>()
        })
        .filter(|seg| !seg.is_empty())
        .collect::<Vec<_>>()
        .join(".");
    if cleaned.is_empty() {
        "event".to_string()
    } else {
        cleaned
    }
}

/// Distributed [`EventBroker`] backed by NATS JetStream.
#[derive(Clone)]
pub struct NatsBroker {
    client: async_nats::Client,
    jetstream: jetstream::Context,
    subject_prefix: String,
    wildcard_subject: String,
}

impl fmt::Debug for NatsBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsBroker")
            .field("subject_prefix", &self.subject_prefix)
            .field("wildcard_subject", &self.wildcard_subject)
            .finish()
    }
}

impl NatsBroker {
    /// Connects to NATS and ensures the configured JetStream stream exists.
    pub async fn connect(url: &str, stream_name: &str) -> Result<Self> {
        let client = async_nats::connect(url)
            .await
            .map_err(|err| RustflowError::Internal(format!("nats connect failed: {err}")))?;
        let jetstream = jetstream::new(client.clone());
        let wildcard_subject = format!("{stream_name}.>");

        jetstream
            .get_or_create_stream(jetstream::stream::Config {
                name: stream_name.to_string(),
                subjects: vec![wildcard_subject.clone()],
                max_messages: STREAM_MAX_MESSAGES,
                max_age: std::time::Duration::from_secs(STREAM_MAX_AGE_SECS),
                ..Default::default()
            })
            .await
            .map_err(|err| {
                RustflowError::Internal(format!("nats stream creation failed: {err}"))
            })?;

        Ok(Self {
            client,
            jetstream,
            subject_prefix: stream_name.to_string(),
            wildcard_subject,
        })
    }
}

#[async_trait]
impl EventBroker for NatsBroker {
    fn broker_name(&self) -> &'static str {
        "nats"
    }

    async fn publish(&self, event: Event) -> Result<()> {
        let sanitized_name = sanitize_subject_suffix(&event.name);
        let subject = format!("{}.{}", self.subject_prefix, sanitized_name);
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;

        self.jetstream
            .publish(subject, payload.into())
            .await
            .map_err(|err| RustflowError::Internal(format!("nats publish failed: {err}")))?
            .await
            .map_err(|err| RustflowError::Internal(format!("nats publish ack failed: {err}")))?;
        Ok(())
    }

    async fn subscribe(&self) -> Result<EventStream> {
        let mut sub = self
            .client
            .subscribe(self.wildcard_subject.clone())
            .await
            .map_err(|err| RustflowError::Internal(format!("nats subscribe failed: {err}")))?;
        let (tx, rx) = mpsc::channel(SUBSCRIBER_BUFFER);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = tx.closed() => break,
                    maybe_msg = sub.next() => {
                        let Some(msg) = maybe_msg else {
                            break;
                        };
                        match serde_json::from_slice::<Event>(&msg.payload) {
                            Ok(event) => {
                                if tx.send(event).await.is_err() {
                                    break;
                                }
                            }
                            Err(err) => {
                                tracing::warn!(error = %err, "dropping malformed event JSON from NATS");
                            }
                        }
                    }
                }
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::sanitize_subject_suffix;

    #[test]
    fn sanitize_subject_suffix_replaces_wildcards_whitespace_and_empty_segments() {
        assert_eq!(sanitize_subject_suffix("flow run.*.>"), "flow_run._._");
        assert_eq!(sanitize_subject_suffix("..a..b.."), "a.b");
        assert_eq!(sanitize_subject_suffix(""), "event");
        assert_eq!(sanitize_subject_suffix("..."), "event");
        assert_eq!(
            sanitize_subject_suffix("rustflow.flow-run.completed"),
            "rustflow.flow-run.completed"
        );
    }
}
