//! Redis Streams [`EventBroker`] using `XADD`, `XREVRANGE`, and blocking `XREAD`.

use std::fmt;

use async_trait::async_trait;
use redis::streams::{StreamRangeReply, StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, Client};
use rustflow_core::{Event, Result, RustflowError};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::{EventBroker, EventStream};

const PAYLOAD_FIELD: &str = "payload";
const SUBSCRIBER_BUFFER: usize = 256;
const XREAD_BLOCK_MS: usize = 500;
const XREAD_COUNT: usize = 64;

/// Distributed [`EventBroker`] backed by a Redis Stream.
#[derive(Clone)]
pub struct RedisStreamsBroker {
    client: Client,
    publisher: redis::aio::MultiplexedConnection,
    stream_key: String,
}

impl fmt::Debug for RedisStreamsBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisStreamsBroker")
            .field("stream_key", &self.stream_key)
            .finish()
    }
}

impl RedisStreamsBroker {
    /// Connects to Redis and creates a broker publishing to `{stream_prefix}:stream`.
    pub async fn connect(url: &str, stream_prefix: &str) -> Result<Self> {
        let client = Client::open(url)
            .map_err(|err| RustflowError::Config(format!("invalid redis URL: {err}")))?;
        let publisher = client
            .get_multiplexed_async_connection()
            .await
            .map_err(|err| RustflowError::Internal(format!("redis connect failed: {err}")))?;
        let stream_key = format!("{stream_prefix}:stream");

        Ok(Self {
            client,
            publisher,
            stream_key,
        })
    }

    /// Returns the underlying Redis Stream key used by this broker.
    #[must_use]
    pub fn stream_key(&self) -> &str {
        &self.stream_key
    }
}

#[async_trait]
impl EventBroker for RedisStreamsBroker {
    fn broker_name(&self) -> &'static str {
        "redis"
    }

    async fn publish(&self, event: Event) -> Result<()> {
        let payload = serde_json::to_string(&event)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let mut conn = self.publisher.clone();
        let _: String = conn
            .xadd(&self.stream_key, "*", &[(PAYLOAD_FIELD, payload.as_str())])
            .await
            .map_err(|err| RustflowError::Internal(format!("redis XADD failed: {err}")))?;
        Ok(())
    }

    async fn subscribe(&self) -> Result<EventStream> {
        // Dedicated connection per subscriber so blocking XREAD never stalls XADD publishes.
        let mut conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .map_err(|err| {
                RustflowError::Internal(format!("redis subscriber connect failed: {err}"))
            })?;

        // Capture the current tail ID BEFORE returning so events published immediately
        // after subscribe() returns are guaranteed to be observed without racing.
        let tail: StreamRangeReply = conn
            .xrevrange_count(&self.stream_key, "+", "-", 1)
            .await
            .map_err(|err| RustflowError::Internal(format!("redis XREVRANGE failed: {err}")))?;
        let mut last_id = tail
            .ids
            .into_iter()
            .next()
            .map_or_else(|| "0-0".to_string(), |entry| entry.id);

        let stream_key = self.stream_key.clone();
        let (tx, rx) = mpsc::channel(SUBSCRIBER_BUFFER);

        tokio::spawn(async move {
            let opts = StreamReadOptions::default()
                .block(XREAD_BLOCK_MS)
                .count(XREAD_COUNT);

            loop {
                if tx.is_closed() {
                    break;
                }

                let reply: redis::RedisResult<Option<StreamReadReply>> = conn
                    .xread_options(&[stream_key.as_str()], &[last_id.as_str()], &opts)
                    .await;

                match reply {
                    Ok(Some(stream_reply)) => {
                        for key in stream_reply.keys {
                            for entry in key.ids {
                                last_id = entry.id;
                                if let Some(raw_val) = entry.map.get(PAYLOAD_FIELD) {
                                    match redis::from_redis_value::<String>(raw_val.clone()) {
                                        Ok(json_str) => {
                                            match serde_json::from_str::<Event>(&json_str) {
                                                Ok(event) => {
                                                    if tx.send(event).await.is_err() {
                                                        return;
                                                    }
                                                }
                                                Err(err) => {
                                                    tracing::warn!(
                                                        error = %err,
                                                        stream = %stream_key,
                                                        "dropping malformed event JSON from redis stream"
                                                    );
                                                }
                                            }
                                        }
                                        Err(err) => {
                                            tracing::warn!(
                                                error = %err,
                                                stream = %stream_key,
                                                "dropping non-string payload from redis stream"
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Ok(None) => continue,
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            stream = %stream_key,
                            "redis XREAD error; stopping stream subscription"
                        );
                        break;
                    }
                }
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
    }
}
