//! Live NATS JetStream integration test (requires running NATS server with `-js`).

#![cfg(feature = "nats")]

use std::time::Duration;

use rustflow_core::{Event, EventId, now_utc};
use rustflow_messaging::{EventBroker, NatsBroker};
use serde_json::json;
use tokio_stream::StreamExt;
use uuid::Uuid;

#[tokio::test]
#[ignore = "Requires running NATS JetStream server (defaults to nats://127.0.0.1:4222)"]
async fn nats_jetstream_publish_subscribe_roundtrip() {
    let url = std::env::var("RUSTFLOW_TEST_NATS_URL")
        .unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());
    let stream_name = format!("RUSTFLOW_TEST_{}", Uuid::now_v7().simple());
    let broker = NatsBroker::connect(&url, &stream_name)
        .await
        .expect("connect nats broker");

    let mut sub1 = broker.subscribe().await.expect("subscribe 1");
    let mut sub2 = broker.subscribe().await.expect("subscribe 2");

    let t0 = now_utc();
    let e1 = Event {
        id: EventId::new(),
        name: "rustflow.test.first".to_string(),
        resource_id: "r1".to_string(),
        resource_kind: "flow_run".to_string(),
        payload: json!({ "seq": 1 }),
        occurred_at: t0,
        received_at: t0,
    };
    let e2 = Event {
        id: EventId::new(),
        name: "rustflow.test.second".to_string(),
        resource_id: "r2".to_string(),
        resource_kind: "flow_run".to_string(),
        payload: json!({ "seq": 2 }),
        occurred_at: t0,
        received_at: t0,
    };

    broker.publish(e1.clone()).await.expect("publish e1");
    broker.publish(e2.clone()).await.expect("publish e2");

    let got1 = tokio::time::timeout(Duration::from_secs(5), async {
        vec![sub1.next().await.unwrap(), sub1.next().await.unwrap()]
    })
    .await
    .expect("sub1 timeout");
    let got2 = tokio::time::timeout(Duration::from_secs(5), async {
        vec![sub2.next().await.unwrap(), sub2.next().await.unwrap()]
    })
    .await
    .expect("sub2 timeout");

    assert_eq!(got1, vec![e1.clone(), e2.clone()]);
    assert_eq!(got2, vec![e1, e2]);

    // Clean up temporary JetStream stream.
    let client = async_nats::connect(&url).await.expect("cleanup connect");
    let js = async_nats::jetstream::new(client);
    let _ = js.delete_stream(&stream_name).await;
}
