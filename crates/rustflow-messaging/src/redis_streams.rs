//! Redis Streams [`EventBroker`] using `XADD`, `XREVRANGE`, and blocking `XREAD`.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use redis::streams::{
    StreamAutoClaimOptions, StreamAutoClaimReply, StreamKey, StreamRangeReply, StreamReadOptions,
    StreamReadReply,
};
use redis::{AsyncCommands, Client};
use rustflow_core::{Event, Result, RustflowError};
use tokio::sync::{RwLock, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use crate::{DeliveryStream, EventBroker, EventDelivery, EventStream};

const PAYLOAD_FIELD: &str = "payload";
const SUBSCRIBER_BUFFER: usize = 256;
const XREAD_BLOCK_MS: usize = 500;
const XREAD_COUNT: usize = 64;
const STREAM_MAX_LEN: usize = 100_000;
const XAUTOCLAIM_INTERVAL: Duration = Duration::from_secs(10);
const XAUTOCLAIM_MIN_IDLE_MS: u64 = 30_000;
const XAUTOCLAIM_COUNT: usize = 32;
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
        start_id: &str,
    ) -> Result<()> {
        let group_res: redis::RedisResult<()> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(stream_key)
            .arg(group)
            .arg(start_id)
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

    async fn dispatch_group_entries(
        stream_reply: StreamReadReply,
        stream_key: &str,
        group_name: &str,
        ack_conn: &redis::aio::MultiplexedConnection,
        tx: &mpsc::Sender<EventDelivery>,
    ) -> (usize, bool) {
        let mut count = 0usize;
        for key in stream_reply.keys {
            for entry in key.ids {
                count += 1;
                let entry_id = entry.id;
                let parsed_event = entry.map.get(PAYLOAD_FIELD).and_then(|raw| {
                    match redis::from_redis_value::<String>(raw.clone()) {
                        Ok(json_str) => match serde_json::from_str::<Event>(&json_str) {
                            Ok(event) => Some(event),
                            Err(err) => {
                                tracing::warn!(
                                    error = %err,
                                    stream = %stream_key,
                                    "dropping malformed event JSON from redis consumer group"
                                );
                                None
                            }
                        },
                        Err(err) => {
                            tracing::warn!(
                                error = %err,
                                stream = %stream_key,
                                "dropping non-string payload from redis consumer group"
                            );
                            None
                        }
                    }
                });

                let Some(event) = parsed_event else {
                    let mut poison_ack = ack_conn.clone();
                    let _: redis::RedisResult<i64> = poison_ack
                        .xack(stream_key, group_name, &[entry_id.as_str()])
                        .await;
                    continue;
                };

                let mut cb_conn = ack_conn.clone();
                let cb_stream = stream_key.to_string();
                let cb_group = group_name.to_string();
                let cb_id = entry_id;
                let delivery = EventDelivery::with_ack(
                    event,
                    Box::new(move || {
                        Box::pin(async move {
                            let res: redis::RedisResult<i64> = cb_conn
                                .xack(&cb_stream, &cb_group, &[cb_id.as_str()])
                                .await;
                            res.map(|_| ()).map_err(|err| {
                                RustflowError::Internal(format!("redis XACK failed: {err}"))
                            })
                        })
                    }),
                );
                if tx.send(delivery).await.is_err() {
                    return (count, false);
                }
            }
        }
        (count, true)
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
        let deliveries = self.subscribe_group_ack(group).await?;
        Ok(Box::pin(deliveries.then(|delivery| async move {
            let event = delivery.event.clone();
            if let Err(err) = delivery.ack().await {
                tracing::warn!(error = %err, "auto-ack failed for redis consumer group event");
            }
            event
        })))
    }

    async fn subscribe_group_ack(&self, group: &str) -> Result<DeliveryStream> {
        let mut conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .map_err(|err| {
                RustflowError::Internal(format!("redis group subscriber connect failed: {err}"))
            })?;
        let mut ack_conn = self
            .client
            .get_multiplexed_async_connection()
            .await
            .map_err(|err| RustflowError::Internal(format!("redis ack connect failed: {err}")))?;

        Self::ensure_group(&mut conn, &self.stream_key, group, "$").await?;

        let consumer = format!(
            "{group}-{}",
            rustflow_core::EventId::new().into_uuid().simple()
        );
        let group_name = group.to_string();
        let client = self.client.clone();
        let stream_key = self.stream_key.clone();
        let (tx, rx) = mpsc::channel(SUBSCRIBER_BUFFER);

        tokio::spawn(async move {
            let new_opts = StreamReadOptions::default()
                .group(group_name.clone(), consumer.clone())
                .block(XREAD_BLOCK_MS)
                .count(XREAD_COUNT);
            let pending_opts = StreamReadOptions::default()
                .group(group_name.clone(), consumer.clone())
                .count(XREAD_COUNT);
            let mut backoff = RECONNECT_INITIAL_BACKOFF;
            let mut drain_pending = true;
            let mut last_reclaim = tokio::time::Instant::now();
            let mut reclaim_cursor = "0-0".to_string();

            loop {
                if tx.is_closed() {
                    break;
                }

                if drain_pending {
                    let pending_reply: redis::RedisResult<Option<StreamReadReply>> = conn
                        .xread_options(&[stream_key.as_str()], &["0"], &pending_opts)
                        .await;
                    match pending_reply {
                        Ok(Some(reply)) => {
                            let (count, ok) = Self::dispatch_group_entries(
                                reply,
                                &stream_key,
                                &group_name,
                                &ack_conn,
                                &tx,
                            )
                            .await;
                            if !ok {
                                return;
                            }
                            if count == 0 {
                                drain_pending = false;
                            }
                            continue;
                        }
                        Ok(None) => {
                            drain_pending = false;
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, stream = %stream_key, group = %group_name, "redis pending drain failed; reconnecting");
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff.saturating_mul(2)).min(RECONNECT_MAX_BACKOFF);
                            loop {
                                if tx.is_closed() {
                                    return;
                                }
                                if let (Ok(new_conn), Ok(new_ack)) = (
                                    client.get_multiplexed_async_connection().await,
                                    client.get_multiplexed_async_connection().await,
                                ) {
                                    conn = new_conn;
                                    ack_conn = new_ack;
                                    let _ = Self::ensure_group(
                                        &mut conn,
                                        &stream_key,
                                        &group_name,
                                        "0",
                                    )
                                    .await;
                                    break;
                                }
                                tokio::time::sleep(backoff).await;
                                backoff = (backoff.saturating_mul(2)).min(RECONNECT_MAX_BACKOFF);
                            }
                            continue;
                        }
                    }
                }

                if last_reclaim.elapsed() >= XAUTOCLAIM_INTERVAL {
                    last_reclaim = tokio::time::Instant::now();
                    let claimed: redis::RedisResult<StreamAutoClaimReply> = conn
                        .xautoclaim_options(
                            &stream_key,
                            &group_name,
                            &consumer,
                            XAUTOCLAIM_MIN_IDLE_MS,
                            &reclaim_cursor,
                            StreamAutoClaimOptions::default().count(XAUTOCLAIM_COUNT),
                        )
                        .await;
                    if let Ok(reply) = claimed {
                        reclaim_cursor = reply.next_stream_id;
                        if !reply.claimed.is_empty() {
                            let read_reply = StreamReadReply {
                                keys: vec![StreamKey {
                                    key: stream_key.clone(),
                                    ids: reply.claimed,
                                }],
                            };
                            let (_, ok) = Self::dispatch_group_entries(
                                read_reply,
                                &stream_key,
                                &group_name,
                                &ack_conn,
                                &tx,
                            )
                            .await;
                            if !ok {
                                return;
                            }
                        }
                    }
                }

                let reply: redis::RedisResult<Option<StreamReadReply>> = conn
                    .xread_options(&[stream_key.as_str()], &[">"], &new_opts)
                    .await;
                match reply {
                    Ok(Some(stream_reply)) => {
                        backoff = RECONNECT_INITIAL_BACKOFF;
                        let (_, ok) = Self::dispatch_group_entries(
                            stream_reply,
                            &stream_key,
                            &group_name,
                            &ack_conn,
                            &tx,
                        )
                        .await;
                        if !ok {
                            return;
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
                        loop {
                            if tx.is_closed() {
                                return;
                            }
                            if let (Ok(new_conn), Ok(new_ack)) = (
                                client.get_multiplexed_async_connection().await,
                                client.get_multiplexed_async_connection().await,
                            ) {
                                conn = new_conn;
                                ack_conn = new_ack;
                                if let Err(group_err) = Self::ensure_group(
                                    &mut conn,
                                    &stream_key,
                                    &group_name,
                                    "0",
                                )
                                .await
                                {
                                    tracing::warn!(
                                        error = %group_err,
                                        stream = %stream_key,
                                        group = %group_name,
                                        "failed to re-ensure redis consumer group after error"
                                    );
                                }
                                drain_pending = true;
                                break;
                            }
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff.saturating_mul(2)).min(RECONNECT_MAX_BACKOFF);
                        }
                    }
                }
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
    }
}
