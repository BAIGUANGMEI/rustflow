//! Reactive sliding-window and proactive `DelayQueue` automation engine with DB recovery.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::Duration as ChronoDuration;
use futures_util::StreamExt;
use rustflow_core::{
    ActionSpec, Automation, AutomationBucket, AutomationId, Event, Result, TriggerSpec, now_utc,
};
use rustflow_messaging::EventBroker;
use rustflow_storage::StorageBackend;
use tokio_util::sync::CancellationToken;
use tokio_util::time::DelayQueue;
use tokio_util::time::delay_queue::Key;

use crate::actions::{ActionContext, ActionExecutor};

const PROACTIVE_PREFIX: &str = "proactive:";

/// Long-running automation engine consuming events from [`EventBroker`] and persisting
/// trigger buckets in [`StorageBackend`] so proactive timers survive restarts.
pub struct AutomationEngine {
    storage: Arc<dyn StorageBackend>,
    broker: Arc<dyn EventBroker>,
    executor: Arc<dyn ActionExecutor>,
    on_triggered: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl fmt::Debug for AutomationEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AutomationEngine")
            .field("storage", &self.storage.backend_name())
            .field("broker", &self.broker.broker_name())
            .finish()
    }
}

fn matches_prefix(pattern: &str, name: &str) -> bool {
    pattern == "*" || pattern.is_empty() || name.starts_with(pattern)
}

fn matches_resource(spec_kind: Option<&str>, spec_id: Option<&str>, event: &Event) -> bool {
    if let Some(kind) = spec_kind
        && event.resource_kind != kind
    {
        return false;
    }
    if let Some(id) = spec_id
        && event.resource_id != id
    {
        return false;
    }
    true
}

impl AutomationEngine {
    #[must_use]
    pub fn new(
        storage: Arc<dyn StorageBackend>,
        broker: Arc<dyn EventBroker>,
        executor: Arc<dyn ActionExecutor>,
    ) -> Self {
        Self {
            storage,
            broker,
            executor,
            on_triggered: None,
        }
    }

    #[must_use]
    pub fn with_triggered_hook(mut self, hook: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.on_triggered = Some(hook);
        self
    }

    /// Runs the automation engine loop until `shutdown` is cancelled.
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        let mut delay_queue: DelayQueue<(AutomationId, String)> = DelayQueue::new();
        let mut active_keys: HashMap<(AutomationId, String), Key> = HashMap::new();

        // Subscribe BEFORE recovering timers or processing events so nothing is missed.
        let mut stream = self.broker.subscribe().await?;
        let recovered = self
            .recover_pending_buckets(&mut delay_queue, &mut active_keys)
            .await?;
        if recovered > 0 {
            tracing::info!(recovered, "recovered pending proactive automation buckets");
        }

        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                maybe_event = stream.next() => {
                    match maybe_event {
                        Some(event) => {
                            if let Err(err) = self.handle_event(&event, &mut delay_queue, &mut active_keys).await {
                                tracing::warn!(event_id = %event.id, event_name = %event.name, error = %err, "automation evaluation failed");
                            }
                        }
                        None => {
                            tracing::info!("event broker stream closed; stopping automation engine");
                            break;
                        }
                    }
                }
                Some(expired) = delay_queue.next(), if !delay_queue.is_empty() => {
                    let target = expired.into_inner();
                    if let Err(err) = self.handle_proactive_expiry(target, &mut active_keys).await {
                        tracing::warn!(error = %err, "proactive automation expiry handler failed");
                    }
                }
            }
        }

        Ok(())
    }

    /// Reloads unfired proactive timer buckets from storage into `delay_queue`.
    pub async fn recover_pending_buckets(
        &self,
        delay_queue: &mut DelayQueue<(AutomationId, String)>,
        active_keys: &mut HashMap<(AutomationId, String), Key>,
    ) -> Result<usize> {
        let pending = self
            .storage
            .automations()
            .list_pending_buckets(PROACTIVE_PREFIX)
            .await?;
        let now = now_utc();
        let mut count = 0usize;

        for bucket in pending {
            let map_key = (bucket.automation_id, bucket.bucket_key.clone());
            if let Some(old_key) = active_keys.remove(&map_key) {
                delay_queue.remove(&old_key);
            }
            let remaining = (bucket.window_end - now).to_std().unwrap_or(Duration::ZERO);
            let dq_key = delay_queue.insert(map_key.clone(), remaining);
            active_keys.insert(map_key, dq_key);
            count += 1;
        }

        Ok(count)
    }

    async fn handle_event(
        &self,
        event: &Event,
        delay_queue: &mut DelayQueue<(AutomationId, String)>,
        active_keys: &mut HashMap<(AutomationId, String), Key>,
    ) -> Result<()> {
        let automations = self
            .storage
            .automations()
            .list_enabled_automations()
            .await?;

        for auto in automations {
            let trigger: TriggerSpec = match serde_json::from_value(auto.trigger_spec.clone()) {
                Ok(t) => t,
                Err(err) => {
                    tracing::warn!(automation_id = %auto.id, error = %err, "skipping automation with invalid trigger_spec");
                    continue;
                }
            };
            let actions: Vec<ActionSpec> = match serde_json::from_value(auto.actions_spec.clone()) {
                Ok(a) => a,
                Err(err) => {
                    tracing::warn!(automation_id = %auto.id, error = %err, "skipping automation with invalid actions_spec");
                    continue;
                }
            };

            match trigger {
                TriggerSpec::Reactive {
                    event_name_prefix,
                    resource_kind,
                    resource_id,
                    threshold,
                    within_ms,
                    group_by_resource,
                } => {
                    if !matches_prefix(&event_name_prefix, &event.name)
                        || !matches_resource(
                            resource_kind.as_deref(),
                            resource_id.as_deref(),
                            event,
                        )
                    {
                        continue;
                    }
                    self.evaluate_reactive(
                        &auto,
                        event,
                        &actions,
                        threshold,
                        within_ms,
                        group_by_resource,
                    )
                    .await?;
                }
                TriggerSpec::Proactive {
                    after_event_prefix,
                    expect_event_prefix,
                    resource_kind,
                    within_ms,
                } => {
                    if !matches_resource(resource_kind.as_deref(), None, event) {
                        continue;
                    }
                    self.evaluate_proactive_event(
                        &auto,
                        event,
                        &after_event_prefix,
                        &expect_event_prefix,
                        within_ms,
                        delay_queue,
                        active_keys,
                    )
                    .await?;
                }
            }
        }

        Ok(())
    }

    async fn evaluate_reactive(
        &self,
        auto: &Automation,
        event: &Event,
        actions: &[ActionSpec],
        threshold: i64,
        within_ms: u64,
        group_by_resource: bool,
    ) -> Result<()> {
        let bucket_key = if group_by_resource {
            format!("reactive:{}", event.resource_id)
        } else {
            "reactive:global".to_string()
        };
        let now = now_utc();
        let window_duration =
            ChronoDuration::milliseconds(i64::try_from(within_ms).unwrap_or(i64::MAX));

        let existing = self
            .storage
            .automations()
            .get_bucket(auto.id, &bucket_key)
            .await?;

        let bucket = match existing {
            Some(mut b) if now <= b.window_end && b.triggered_at.is_none() => {
                b.count += 1;
                b
            }
            _ => AutomationBucket {
                automation_id: auto.id,
                bucket_key: bucket_key.clone(),
                count: 1,
                window_start: now,
                window_end: now + window_duration,
                triggered_at: None,
            },
        };

        let saved = self.storage.automations().upsert_bucket(&bucket).await?;
        if saved.count >= threshold {
            let won = self
                .storage
                .automations()
                .mark_bucket_triggered(auto.id, &bucket_key, now)
                .await?;
            if won {
                let ctx = ActionContext {
                    automation_id: auto.id,
                    automation_name: auto.name.clone(),
                    trigger_kind: "reactive".to_string(),
                    reason: format!(
                        "event `{}` reached threshold {}/{}",
                        event.name, saved.count, threshold
                    ),
                    resource_id: event.resource_id.clone(),
                    resource_kind: event.resource_kind.clone(),
                    event: Some(event.clone()),
                    triggered_at: now,
                };
                self.fire_actions(actions, &ctx).await;
            }
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_proactive_event(
        &self,
        auto: &Automation,
        event: &Event,
        after_event_prefix: &str,
        expect_event_prefix: &str,
        within_ms: u64,
        delay_queue: &mut DelayQueue<(AutomationId, String)>,
        active_keys: &mut HashMap<(AutomationId, String), Key>,
    ) -> Result<()> {
        let bucket_key = format!("{PROACTIVE_PREFIX}{}", event.resource_id);
        let map_key = (auto.id, bucket_key.clone());

        if matches_prefix(expect_event_prefix, &event.name) {
            if let Some(dq_key) = active_keys.remove(&map_key) {
                delay_queue.remove(&dq_key);
            }
            let _ = self
                .storage
                .automations()
                .delete_bucket(auto.id, &bucket_key)
                .await?;
            return Ok(());
        }

        if matches_prefix(after_event_prefix, &event.name) {
            if let Some(old_key) = active_keys.remove(&map_key) {
                delay_queue.remove(&old_key);
            }
            let now = now_utc();
            let window_duration =
                ChronoDuration::milliseconds(i64::try_from(within_ms).unwrap_or(i64::MAX));
            let bucket = AutomationBucket {
                automation_id: auto.id,
                bucket_key,
                count: 1,
                window_start: now,
                window_end: now + window_duration,
                triggered_at: None,
            };
            self.storage.automations().upsert_bucket(&bucket).await?;
            let dq_key = delay_queue.insert(map_key.clone(), Duration::from_millis(within_ms));
            active_keys.insert(map_key, dq_key);
        }

        Ok(())
    }

    async fn handle_proactive_expiry(
        &self,
        (automation_id, bucket_key): (AutomationId, String),
        active_keys: &mut HashMap<(AutomationId, String), Key>,
    ) -> Result<()> {
        active_keys.remove(&(automation_id, bucket_key.clone()));

        let auto = match self
            .storage
            .automations()
            .get_automation(automation_id)
            .await
        {
            Ok(a) if a.enabled => a,
            Ok(_) | Err(_) => return Ok(()),
        };

        let now = now_utc();
        let won = self
            .storage
            .automations()
            .mark_bucket_triggered(automation_id, &bucket_key, now)
            .await?;
        if !won {
            return Ok(());
        }

        let actions: Vec<ActionSpec> =
            serde_json::from_value(auto.actions_spec.clone()).unwrap_or_default();
        let resource_kind = serde_json::from_value::<TriggerSpec>(auto.trigger_spec.clone())
            .ok()
            .and_then(|t| match t {
                TriggerSpec::Proactive { resource_kind, .. } => resource_kind,
                TriggerSpec::Reactive { .. } => None,
            })
            .unwrap_or_else(|| "unknown".to_string());
        let resource_id = bucket_key
            .strip_prefix(PROACTIVE_PREFIX)
            .unwrap_or(&bucket_key)
            .to_string();

        let ctx = ActionContext {
            automation_id: auto.id,
            automation_name: auto.name.clone(),
            trigger_kind: "proactive".to_string(),
            reason: format!("expected event did not arrive in time for `{resource_id}`"),
            resource_id,
            resource_kind,
            event: None,
            triggered_at: now,
        };
        self.fire_actions(&actions, &ctx).await;
        Ok(())
    }

    async fn fire_actions(&self, actions: &[ActionSpec], ctx: &ActionContext) {
        if let Some(ref hook) = self.on_triggered {
            hook();
        }
        for action in actions {
            if let Err(err) = self.executor.execute(action, ctx).await {
                tracing::warn!(
                    automation = %ctx.automation_name,
                    trigger = %ctx.trigger_kind,
                    error = %err,
                    "automation action execution failed"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use rustflow_core::{EventId, UpsertAutomation};
    use rustflow_messaging::InMemoryBroker;
    use rustflow_storage::SqliteStorage;
    use serde_json::json;

    use super::*;

    #[derive(Debug, Default)]
    struct RecordingExecutor {
        calls: Mutex<Vec<ActionContext>>,
    }

    #[async_trait]
    impl ActionExecutor for RecordingExecutor {
        async fn execute(&self, _action: &ActionSpec, ctx: &ActionContext) -> Result<()> {
            self.calls.lock().expect("lock").push(ctx.clone());
            Ok(())
        }
    }

    fn mk_event(name: &str, resource_id: &str, resource_kind: &str) -> Event {
        let now = now_utc();
        Event {
            id: EventId::new(),
            name: name.to_string(),
            resource_id: resource_id.to_string(),
            resource_kind: resource_kind.to_string(),
            payload: json!({}),
            occurred_at: now,
            received_at: now,
        }
    }

    #[tokio::test]
    async fn reactive_threshold_and_window_reset() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let broker = Arc::new(InMemoryBroker::new(64));
        let recorder = Arc::new(RecordingExecutor::default());

        storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "two-failures".to_string(),
                enabled: true,
                trigger: TriggerSpec::Reactive {
                    event_name_prefix: "rustflow.flow-run.failed".to_string(),
                    resource_kind: Some("flow_run".to_string()),
                    resource_id: None,
                    threshold: 2,
                    within_ms: 5_000,
                    group_by_resource: false,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "warn".to_string(),
                    message: "alert".to_string(),
                }],
            })
            .await
            .unwrap();

        let shutdown = CancellationToken::new();
        let engine = AutomationEngine::new(storage.clone(), broker.clone(), recorder.clone());
        let handle = tokio::spawn(engine.run(shutdown.child_token()));
        tokio::time::sleep(Duration::from_millis(20)).await;

        broker
            .publish(mk_event("rustflow.flow-run.failed", "r1", "flow_run"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(recorder.calls.lock().unwrap().len(), 0);

        broker
            .publish(mk_event("rustflow.flow-run.failed", "r2", "flow_run"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(recorder.calls.lock().unwrap().len(), 1);

        // Next window resets cleanly and requires 2 more events to trigger again.
        broker
            .publish(mk_event("rustflow.flow-run.failed", "r3", "flow_run"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(recorder.calls.lock().unwrap().len(), 1);

        broker
            .publish(mk_event("rustflow.flow-run.failed", "r4", "flow_run"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(recorder.calls.lock().unwrap().len(), 2);

        shutdown.cancel();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn proactive_fires_on_expiry_and_disarms_on_expect_event() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let broker = Arc::new(InMemoryBroker::new(64));
        let recorder = Arc::new(RecordingExecutor::default());

        storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "sla-check".to_string(),
                enabled: true,
                trigger: TriggerSpec::Proactive {
                    after_event_prefix: "rustflow.flow-run.running".to_string(),
                    expect_event_prefix: "rustflow.flow-run.completed".to_string(),
                    resource_kind: Some("flow_run".to_string()),
                    within_ms: 150,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "error".to_string(),
                    message: "timeout".to_string(),
                }],
            })
            .await
            .unwrap();

        let shutdown = CancellationToken::new();
        let engine = AutomationEngine::new(storage, broker.clone(), recorder.clone());
        let handle = tokio::spawn(engine.run(shutdown.child_token()));
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Run A starts and completes before timeout -> disarmed.
        broker
            .publish(mk_event("rustflow.flow-run.running", "run-a", "flow_run"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        broker
            .publish(mk_event("rustflow.flow-run.completed", "run-a", "flow_run"))
            .await
            .unwrap();

        // Run B starts and stalls -> fires proactive action.
        broker
            .publish(mk_event("rustflow.flow-run.running", "run-b", "flow_run"))
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(260)).await;
        {
            let calls = recorder.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].trigger_kind, "proactive");
            assert_eq!(calls[0].resource_id, "run-b");
        }

        shutdown.cancel();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn proactive_recovers_pending_buckets_after_restart() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let broker = Arc::new(InMemoryBroker::new(16));
        let recorder = Arc::new(RecordingExecutor::default());

        let auto = storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "recover-me".to_string(),
                enabled: true,
                trigger: TriggerSpec::Proactive {
                    after_event_prefix: "rustflow.flow-run.running".to_string(),
                    expect_event_prefix: "rustflow.flow-run.completed".to_string(),
                    resource_kind: Some("flow_run".to_string()),
                    within_ms: 5_000,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "warn".to_string(),
                    message: "recovered".to_string(),
                }],
            })
            .await
            .unwrap();

        let now = now_utc();
        storage
            .automations()
            .upsert_bucket(&AutomationBucket {
                automation_id: auto.id,
                bucket_key: "proactive:crashed-run-1".to_string(),
                count: 1,
                window_start: now - ChronoDuration::milliseconds(1_000),
                window_end: now + ChronoDuration::milliseconds(100),
                triggered_at: None,
            })
            .await
            .unwrap();

        let shutdown = CancellationToken::new();
        let engine = AutomationEngine::new(storage, broker, recorder.clone());
        let handle = tokio::spawn(engine.run(shutdown.child_token()));

        tokio::time::sleep(Duration::from_millis(220)).await;
        {
            let calls = recorder.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].resource_id, "crashed-run-1");
        }

        shutdown.cancel();
        handle.await.unwrap().unwrap();
    }
}
