//! Redis Streams [`EventBroker`] using `XADD`, `XREVRANGE`, and blocking `XREAD`.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use redis::streams::{StreamRangeReply, StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, Client};
use rustflow_core::{Event, Result, RustflowError};
use tokio::sync::{RwLock, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use crate::{EventBroker, EventStream};

const PAYLOAD_FIELD: &str = "payload";
const SUBSCRIBER_BUFFER: usize = 256;
const XREAD_BLOCK_MS: usize = 500;
const XREAD_COUNT: usize = 64;
const STREAM_MAX_LEN: usize = 100_000;
const RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Distributed [`EventBroker`] backed by a Redis Stream.
#[derive(Clone)]
pub struct RedisStreamsBroker {
    client: Client,
    publisher: Arc<RwLock<redis::aio::MultiplexedConnection>>,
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
            publisher: Arc::new(RwLock::new(publisher)),
            stream_key,
        })
    }

    /// Returns the underlying Redis Stream key used by this broker.
    #[must_use]
    pub fn stream_key(&self) -> &str {
        &self.stream_key
    }

    async fn ensure_group(
        conn: &mut redis::aio::MultiplexedConnection,
        stream_key: &str,
        group: &str,
    ) -> Result<()> {
        let group_res: redis::RedisResult<()> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(stream_key)
            .arg(group)
            .arg("$")
            .arg("MKSTREAM")
            .query_async(conn)
            .await;
        if let Err(err) = group_res {
            let msg = err.to_string();
            if !msg.contains("BUSYGROUP") {
                return Err(RustflowError::Internal(format!(
                    "redis XGROUP CREATE failed: {err}"
                )));
            }
        }
        Ok(())
    }

    async fn xadd_with_conn(
        conn: &mut redis::aio::MultiplexedConnection,
        stream_key: &str,
        payload: &str,
    ) -> redis::RedisResult<String> {
        redis::cmd("XADD")
            .arg(stream_key)
            .arg("MAXLEN")
            .arg("~")
            .arg(STREAM_MAX_LEN)
            .arg("*")
            .arg(PAYLOAD_FIELD)
            .arg(payload)
            .query_async(conn)
            .await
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
        let mut conn = self.publisher.read().await.clone();
        match Self::xadd_with_conn(&mut conn, &self.stream_key, &payload).await {
            Ok(_) => Ok(()),
            Err(first_err) => {
                tracing::warn!(error = %first_err, stream = %self.stream_key, "redis XADD failed; reconnecting once");
                let mut writer = self.publisher.write().await;
                let fresh = self
                    .client
                    .get_multiplexed_async_connection()
                    .await
                    .map_err(|err| {
                        RustflowError::Internal(format!(
                            "redis reconnect failed after XADD error ({first_err}): {err}"
                        ))
                    })?;
                *writer = fresh.clone();
                drop(writer);
                let mut retry_conn = fresh;
                Self::xadd_with_conn(&mut retry_conn, &self.stream_key, &payload)
                    .await
                    .map_err(|err| RustflowError::Internal(format!("redis XADD failed: {err}")))?;
                Ok(())
            }
        }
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

        let client = self.client.clone();
        let stream_key = self.stream_key.clone();
        let (tx, rx) = mpsc::channel(SUBSCRIBER_BUFFER);

        tokio::spawn(async move {
            let opts = StreamReadOptions::default()
                .block(XREAD_BLOCK_MS)
                .count(XREAD_COUNT);
            let mut backoff = RECONNECT_INITIAL_BACKOFF;

            loop {
                if tx.is_closed() {
                    break;
                }

                let reply: redis::RedisResult<Option<StreamReadReply>> = conn
                    .xread_options(&[stream_key.as_str()], &[last_id.as_str()], &opts)
                    .await;

                match reply {
                    Ok(Some(stream_reply)) => {
                        backoff = RECONNECT_INITIAL_BACKOFF;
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
                    Ok(None) => {
                        backoff = RECONNECT_INITIAL_BACKOFF;
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            stream = %stream_key,
                            backoff_ms = backoff.as_millis() as u64,
                            "redis XREAD error; reconnecting subscription from last_id"
                        );
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff.saturating_mul(2)).min(RECONNECT_MAX_BACKOFF);
                        loop {
                            if tx.is_closed() {
                                return;
                            }
                            match client.get_multiplexed_async_connection().await {
                                Ok(new_conn) => {
                                    conn = new_conn;
                                    break;
                                }
                                Err(reconn_err) => {
                                    tracing::warn!(
                                        error = %reconn_err,
                                        stream = %stream_key,
                                        backoff_ms = backoff.as_millis() as u64,
                                        "redis subscriber reconnect failed; retrying"
                                    );
                                    tokio::time::sleep(backoff).await;
                                    backoff =
                                        (backoff.saturating_mul(2)).min(RECONNECT_MAX_BACKOFF);
                                }
                            }
                        }
                    }
                }
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    async fn subscribe_group(&self, group: &str) -> Result<EventStream> {
        let mut conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .map_err(|err| {
                RustflowError::Internal(format!("redis group subscriber connect failed: {err}"))
            })?;

        Self::ensure_group(&mut conn, &self.stream_key, group).await?;

        let consumer = format!(
            "{group}-{}",
            rustflow_core::EventId::new().into_uuid().simple()
        );
        let group_name = group.to_string();
        let client = self.client.clone();
        let stream_key = self.stream_key.clone();
        let (tx, rx) = mpsc::channel(SUBSCRIBER_BUFFER);

        tokio::spawn(async move {
            let opts = StreamReadOptions::default()
                .group(group_name.clone(), consumer.clone())
                .block(XREAD_BLOCK_MS)
                .count(XREAD_COUNT);
            let mut backoff = RECONNECT_INITIAL_BACKOFF;

            loop {
                if tx.is_closed() {
                    break;
                }
                let reply: redis::RedisResult<Option<StreamReadReply>> = conn
                    .xread_options(&[stream_key.as_str()], &[">"], &opts)
                    .await;
                match reply {
                    Ok(Some(stream_reply)) => {
                        backoff = RECONNECT_INITIAL_BACKOFF;
                        for key in stream_reply.keys {
                            for entry in key.ids {
                                let entry_id = entry.id;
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
                                                        "dropping malformed event JSON from redis consumer group"
                                                    );
                                                }
                                            }
                                        }
                                        Err(err) => {
                                            tracing::warn!(
                                                error = %err,
                                                stream = %stream_key,
                                                "dropping non-string payload from redis consumer group"
                                            );
                                        }
                                    }
                                }
                                let ack_res: redis::RedisResult<i64> = conn
                                    .xack(&stream_key, &group_name, &[entry_id.as_str()])
                                    .await;
                                if let Err(ack_err) = ack_res {
                                    tracing::warn!(
                                        error = %ack_err,
                                        stream = %stream_key,
                                        group = %group_name,
                                        "redis XACK failed"
                                    );
                                }
                            }
                        }
                    }
                    Ok(None) => {
                        backoff = RECONNECT_INITIAL_BACKOFF;
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            stream = %stream_key,
                            group = %group_name,
                            backoff_ms = backoff.as_millis() as u64,
                            "redis XREADGROUP error; backing off and reconnecting"
                        );
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff.saturating_mul(2)).min(RECONNECT_MAX_BACKOFF);
                        if let Ok(new_conn) = client.get_multiplexed_async_connection().await {
                            conn = new_conn;
                        }
                        if let Err(group_err) =
                            Self::ensure_group(&mut conn, &stream_key, &group_name).await
                        {
                            tracing::warn!(
                                error = %group_err,
                                stream = %stream_key,
                                group = %group_name,
                                "failed to re-ensure redis consumer group after error"
                            );
                        }
                    }
                }
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
    }
}
