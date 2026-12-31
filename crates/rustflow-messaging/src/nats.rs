//! NATS JetStream [`EventBroker`] adapter (feature-gated behind `nats`).

use std::fmt;

use async_nats::jetstream;
use async_trait::async_trait;
use futures_util::StreamExt;
use rustflow_core::{Event, Result, RustflowError};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::{DeliveryStream, EventBroker, EventDelivery, EventStream};

const SUBSCRIBER_BUFFER: usize = 256;
const STREAM_MAX_MESSAGES: i64 = 100_000;
const STREAM_MAX_AGE_SECS: u64 = 7 * 24 * 3600;
const RECONNECT_INITIAL_BACKOFF: std::time::Duration = std::time::Duration::from_millis(200);
const RECONNECT_MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(5);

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
            jetstream,
            subject_prefix: stream_name.to_string(),
            wildcard_subject,
        })
    }

    async fn get_or_create_consumer(
        stream: &jetstream::stream::Stream,
        durable_name: Option<&str>,
        config: jetstream::consumer::pull::Config,
    ) -> std::result::Result<
        jetstream::consumer::Consumer<jetstream::consumer::pull::Config>,
        async_nats::Error,
    > {
        match durable_name {
            Some(name) => Ok(stream.get_or_create_consumer(name, config).await?),
            None => Ok(stream.create_consumer(config).await?),
        }
    }

    async fn spawn_jetstream_consumer(
        &self,
        durable_name: Option<String>,
        defer_ack: bool,
    ) -> Result<DeliveryStream> {
        let stream = self
            .jetstream
            .get_stream(&self.subject_prefix)
            .await
            .map_err(|err| {
                RustflowError::Internal(format!("nats jetstream get_stream failed: {err}"))
            })?;
        let base_config = jetstream::consumer::pull::Config {
            durable_name: durable_name.clone(),
            filter_subject: self.wildcard_subject.clone(),
            deliver_policy: jetstream::consumer::DeliverPolicy::New,
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        };
        let consumer =
            Self::get_or_create_consumer(&stream, durable_name.as_deref(), base_config.clone())
                .await
                .map_err(|err| {
                    RustflowError::Internal(format!("nats jetstream create_consumer failed: {err}"))
                })?;
        let mut messages = consumer.messages().await.map_err(|err| {
            RustflowError::Internal(format!("nats jetstream consumer messages failed: {err}"))
        })?;

        let jetstream = self.jetstream.clone();
        let stream_name = self.subject_prefix.clone();
        let (tx, rx) = mpsc::channel(SUBSCRIBER_BUFFER);

        tokio::spawn(async move {
            let mut backoff = RECONNECT_INITIAL_BACKOFF;
            let mut last_stream_seq: Option<u64> = None;
            loop {
                tokio::select! {
                    () = tx.closed() => break,
                    maybe_msg = messages.next() => {
                        match maybe_msg {
                            Some(Ok(msg)) => {
                                backoff = RECONNECT_INITIAL_BACKOFF;
                                if let Ok(info) = msg.info() {
                                    last_stream_seq = Some(info.stream_sequence);
                                }
                                match serde_json::from_slice::<Event>(&msg.payload) {
                                    Ok(event) => {
                                        let delivery = if defer_ack {
                                            EventDelivery::with_ack(
                                                event,
                                                Box::new(move || {
                                                    Box::pin(async move {
                                                        msg.ack().await.map_err(|err| {
                                                            RustflowError::Internal(format!(
                                                                "nats JetStream ack failed: {err}"
                                                            ))
                                                        })
                                                    })
                                                }),
                                            )
                                        } else {
                                            if let Err(err) = msg.ack().await {
                                                tracing::warn!(error = %err, "failed to ack NATS JetStream message");
                                            }
                                            EventDelivery::auto_acked(event)
                                        };
                                        if tx.send(delivery).await.is_err() {
                                            break;
                                        }
                                    }
                                    Err(err) => {
                                        tracing::warn!(error = %err, "dropping malformed event JSON from NATS JetStream");
                                        if let Err(ack_err) = msg.ack().await {
                                            tracing::warn!(error = %ack_err, "failed to ack malformed NATS JetStream message");
                                        }
                                    }
                                }
                            }
                            Some(Err(err)) => {
                                tracing::warn!(error = %err, stream = %stream_name, "NATS JetStream consumer error; reconnecting");
                                loop {
                                    if tx.is_closed() {
                                        return;
                                    }
                                    tokio::time::sleep(backoff).await;
                                    backoff = (backoff.saturating_mul(2)).min(RECONNECT_MAX_BACKOFF);
                                    let mut cfg = base_config.clone();
                                    if durable_name.is_none()
                                        && let Some(seq) = last_stream_seq
                                    {
                                        cfg.deliver_policy =
                                            jetstream::consumer::DeliverPolicy::ByStartSequence {
                                                start_sequence: seq.saturating_add(1),
                                            };
                                    }
                                    if let Ok(s) = jetstream.get_stream(&stream_name).await
                                        && let Ok(c) = Self::get_or_create_consumer(&s, durable_name.as_deref(), cfg).await
                                        && let Ok(m) = c.messages().await
                                    {
                                        messages = m;
                                        break;
                                    }
                                }
                            }
                            None => {
                                tracing::warn!(stream = %stream_name, "NATS JetStream consumer stream closed; reconnecting");
                                loop {
                                    if tx.is_closed() {
                                        return;
                                    }
                                    tokio::time::sleep(backoff).await;
                                    backoff = (backoff.saturating_mul(2)).min(RECONNECT_MAX_BACKOFF);
                                    let mut cfg = base_config.clone();
                                    if durable_name.is_none()
                                        && let Some(seq) = last_stream_seq
                                    {
                                        cfg.deliver_policy =
                                            jetstream::consumer::DeliverPolicy::ByStartSequence {
                                                start_sequence: seq.saturating_add(1),
                                            };
                                    }
                                    if let Ok(s) = jetstream.get_stream(&stream_name).await
                                        && let Ok(c) = Self::get_or_create_consumer(&s, durable_name.as_deref(), cfg).await
                                        && let Ok(m) = c.messages().await
                                    {
                                        messages = m;
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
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
        let deliveries = self.spawn_jetstream_consumer(None, false).await?;
        Ok(Box::pin(deliveries.map(|d| d.event)))
    }

    async fn subscribe_group(&self, group: &str) -> Result<EventStream> {
        let deliveries = self
            .spawn_jetstream_consumer(Some(group.to_string()), false)
            .await?;
        Ok(Box::pin(deliveries.map(|d| d.event)))
    }

    async fn subscribe_group_ack(&self, group: &str) -> Result<DeliveryStream> {
        self.spawn_jetstream_consumer(Some(group.to_string()), true)
            .await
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
