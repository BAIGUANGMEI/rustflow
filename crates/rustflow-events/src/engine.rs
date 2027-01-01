//! Reactive sliding-window and proactive `DelayQueue` automation engine with DB recovery.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use futures_util::StreamExt;
use rustflow_core::{
    ActionSpec, Automation, AutomationId, Event, MAX_TRIGGER_WITHIN_MS, Result, RustflowError,
    TriggerSpec, now_utc,
};
use rustflow_messaging::EventBroker;
use rustflow_storage::StorageBackend;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tokio_util::time::DelayQueue;
use tokio_util::time::delay_queue::Key;

use crate::actions::{ActionContext, ActionExecutor};
use crate::rule_index::RuleIndex;

const PROACTIVE_PREFIX: &str = "proactive:";
const MAX_CONCURRENT_ACTIONS: usize = 32;
const MAX_QUEUED_ACTION_TASKS: usize = 256;
const RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(200);
const RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(5);
const PROACTIVE_SWEEP_INTERVAL: Duration = Duration::from_secs(5);
const PROACTIVE_RETRY_DELAY: Duration = Duration::from_secs(5);
const AUTOMATION_CONSUMER_GROUP: &str = "rustflow-automation-engine";
const EVENT_DEDUP_RETENTION_SECS: i64 = 7 * 24 * 3600;

fn compute_window_end(
    now: chrono::DateTime<Utc>,
    within_ms: u64,
) -> Result<(chrono::DateTime<Utc>, Duration)> {
    let bounded_ms = within_ms.min(MAX_TRIGGER_WITHIN_MS);
    let chrono_dur =
        ChronoDuration::try_milliseconds(i64::try_from(bounded_ms).unwrap_or(i64::MAX))
            .ok_or_else(|| {
                RustflowError::InvalidInput("trigger within_ms out of range".to_string())
            })?;
    let end = now.checked_add_signed(chrono_dur).ok_or_else(|| {
        RustflowError::InvalidInput("trigger window_end timestamp out of range".to_string())
    })?;
    Ok((end, Duration::from_millis(bounded_ms)))
}

/// Long-running automation engine consuming events from [`EventBroker`] and persisting
/// trigger buckets in [`StorageBackend`] so proactive timers survive restarts.
pub struct AutomationEngine {
    storage: Arc<dyn StorageBackend>,
    broker: Arc<dyn EventBroker>,
    executor: Arc<dyn ActionExecutor>,
    durable: bool,
    rules: tokio::sync::Mutex<Option<(i64, Arc<RuleIndex>)>>,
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
            durable: false,
            rules: Default::default(),
            on_triggered: None,
        }
    }

    #[must_use]
    pub fn with_triggered_hook(mut self, hook: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.on_triggered = Some(hook);
        self
    }

    /// Read the persistent automation inbox independently of live broker fanout.
    #[must_use]
    pub fn with_durable_inbox(mut self) -> Self {
        self.durable = true;
        self
    }

    /// Runs the automation engine loop until `shutdown` is cancelled.
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        let mut delay_queue: DelayQueue<(AutomationId, String)> = DelayQueue::new();
        let mut active_keys: HashMap<(AutomationId, String), (Key, chrono::DateTime<Utc>)> =
            HashMap::new();
        let mut action_tasks: JoinSet<()> = JoinSet::new();
        let action_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_ACTIONS));

        // Subscribe BEFORE recovering timers or processing events so nothing is missed.
        let mut inbox_tick = tokio::time::interval(Duration::from_millis(50));
        inbox_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut stream: rustflow_messaging::DeliveryStream = if self.durable {
            Box::pin(futures_util::stream::pending())
        } else {
            self.broker
                .subscribe_group_ack(AUTOMATION_CONSUMER_GROUP)
                .await?
        };
        let recovered = match self
            .recover_pending_buckets(&mut delay_queue, &mut active_keys)
            .await
        {
            Ok(count) => count,
            Err(err) if self.durable => {
                // An initial storage outage must not permanently stop the inbox.
                // The regular sweep reloads both new and overdue timers.
                tracing::warn!(error=%err,"timer recovery deferred to next sweep");
                0
            }
            Err(err) => return Err(err),
        };
        if recovered > 0 {
            tracing::info!(recovered, "recovered pending proactive automation buckets");
        }
        let mut sweep_tick = tokio::time::interval(PROACTIVE_SWEEP_INTERVAL);
        sweep_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        sweep_tick.tick().await;

        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                Some(_) = action_tasks.join_next(), if !action_tasks.is_empty() => {}
                _ = sweep_tick.tick() => {
                    if let Err(err) = self.recover_missing_pending_buckets(&mut delay_queue, &mut active_keys).await {
                        tracing::warn!(error = %err, "periodic proactive bucket sweep failed");
                    }
                }
                _ = inbox_tick.tick(), if self.durable => {
                    let repo=self.storage.events();
                    let jobs=match repo.claim_jobs(rustflow_storage::Lane::Evaluate,now_utc().timestamp_millis(),32).await {
                        Ok(jobs)=>jobs,
                        Err(err)=>{tracing::warn!(error=%err,"automation inbox scan failed");continue;}
                    };
                    if jobs.len()==32 { inbox_tick.reset_immediately(); }
                    let mut done=Vec::with_capacity(jobs.len());
                    for (job,event) in crate::ingestor::load_events(repo,jobs).await {
                        let result=match event {
                            Ok(event)=>self.handle_event(&event,&mut delay_queue,&mut active_keys,&mut action_tasks,&action_sem).await,
                            Err(err)=>Err(err)
                        };
                        match result {
                            Ok(())=>done.push(job),
                            Err(err)=>{
                                tracing::warn!(event_id=%job.id,error=%err,"automation evaluation failed");
                                if let Err(err)=repo.retry_job(&job,crate::ingestor::retry_at(&job),"evaluation failed",job.attempts>=12).await {
                                    tracing::warn!(event_id=%job.id,error=%err,"inbox lease will expire");
                                }
                            }
                        }
                    }
                    crate::ingestor::acknowledge(repo,&done).await;
                }
                maybe_delivery = stream.next() => {
                    match maybe_delivery {
                        Some(delivery) => {
                            let event = delivery.event.clone();
                            match self.handle_event(&event, &mut delay_queue, &mut active_keys, &mut action_tasks, &action_sem).await {
                                Ok(()) => {
                                    if let Err(ack_err) = delivery.ack().await {
                                        tracing::warn!(event_id = %event.id, error = %ack_err, "failed to ack processed event");
                                    }
                                }
                                Err(err) => {
                                    tracing::warn!(event_id = %event.id, event_name = %event.name, error = %err, "automation evaluation failed; leaving unacked for retry");
                                }
                            }
                        }
                        None => {
                            if shutdown.is_cancelled() {
                                break;
                            }
                            tracing::warn!("event broker stream closed; re-subscribing with backoff");
                            let mut backoff = RECONNECT_INITIAL_BACKOFF;
                            let next_stream = loop {
                                tokio::select! {
                                    () = shutdown.cancelled() => break None,
                                    () = tokio::time::sleep(backoff) => {}
                                }
                                match self.broker.subscribe_group_ack(AUTOMATION_CONSUMER_GROUP).await {
                                    Ok(s) => break Some(s),
                                    Err(err) => {
                                        tracing::warn!(
                                            error = %err,
                                            backoff_ms = backoff.as_millis() as u64,
                                            "automation engine re-subscribe failed; retrying"
                                        );
                                        backoff = (backoff.saturating_mul(2)).min(RECONNECT_MAX_BACKOFF);
                                    }
                                }
                            };
                            match next_stream {
                                Some(s) => {
                                    stream = s;
                                    let _ = self.recover_missing_pending_buckets(&mut delay_queue, &mut active_keys).await;
                                }
                                None => break,
                            }
                        }
                    }
                }
                Some(expired) = delay_queue.next(), if !delay_queue.is_empty() => {
                    let target = expired.into_inner();
                    if let Err(err) = self.handle_proactive_expiry(target.clone(), &mut delay_queue, &mut active_keys, &mut action_tasks, &action_sem).await {
                        tracing::warn!(error = %err, "proactive automation expiry handler failed; scheduling retry");
                        if let std::collections::hash_map::Entry::Vacant(entry) =
                            active_keys.entry(target)
                        {
                            let dq_key =
                                delay_queue.insert(entry.key().clone(), PROACTIVE_RETRY_DELAY);
                            entry.insert((dq_key, now_utc() + chrono::Duration::seconds(5)));
                        }
                    }
                }
            }
        }

        while action_tasks.join_next().await.is_some() {}
        Ok(())
    }

    async fn recover_missing_pending_buckets(
        &self,
        delay_queue: &mut DelayQueue<(AutomationId, String)>,
        active_keys: &mut HashMap<(AutomationId, String), (Key, chrono::DateTime<Utc>)>,
    ) -> Result<usize> {
        let pending = self
            .storage
            .automations()
            .list_pending_buckets(PROACTIVE_PREFIX)
            .await?;
        let now = now_utc();
        let mut live_keys = std::collections::HashSet::with_capacity(pending.len());
        let mut count = 0usize;
        for bucket in pending {
            let map_key = (bucket.automation_id, bucket.bucket_key.clone());
            live_keys.insert(map_key.clone());
            if let Some((_, existing_end)) = active_keys.get(&map_key)
                && *existing_end == bucket.window_end
            {
                continue;
            }
            if let Some((old_key, _)) = active_keys.remove(&map_key) {
                delay_queue.remove(&old_key);
            }
            let remaining = (bucket.window_end - now).to_std().unwrap_or(Duration::ZERO);
            let dq_key = delay_queue.insert(map_key.clone(), remaining);
            active_keys.insert(map_key, (dq_key, bucket.window_end));
            count += 1;
        }
        active_keys.retain(|k, (dq_key, _)| {
            if live_keys.contains(k) {
                true
            } else {
                delay_queue.remove(dq_key);
                false
            }
        });
        Ok(count)
    }

    /// Reloads unfired proactive timer buckets from storage into `delay_queue`.
    pub async fn recover_pending_buckets(
        &self,
        delay_queue: &mut DelayQueue<(AutomationId, String)>,
        active_keys: &mut HashMap<(AutomationId, String), (Key, chrono::DateTime<Utc>)>,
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
            if let Some((old_key, _)) = active_keys.remove(&map_key) {
                delay_queue.remove(&old_key);
            }
            let remaining = (bucket.window_end - now).to_std().unwrap_or(Duration::ZERO);
            let dq_key = delay_queue.insert(map_key.clone(), remaining);
            active_keys.insert(map_key, (dq_key, bucket.window_end));
            count += 1;
        }

        Ok(count)
    }

    async fn rule_index(&self) -> Result<Arc<RuleIndex>> {
        let repo = self.storage.automations();
        let mut cache = self.rules.lock().await;
        // Read the revision first. An edit during the reload is seen at
        // latest by the next event. Never use stale rules on a read error.
        let revision = repo.automation_revision().await?;
        if let Some((saved, rules)) = cache.as_ref()
            && Some(*saved) == revision
        {
            return Ok(Arc::clone(rules));
        }
        let rules = Arc::new(RuleIndex::build(repo.list_enabled_automations().await?));
        *cache = revision.map(|rev| (rev, Arc::clone(&rules)));
        Ok(rules)
    }

    async fn handle_event(
        &self,
        event: &Event,
        delay_queue: &mut DelayQueue<(AutomationId, String)>,
        active_keys: &mut HashMap<(AutomationId, String), (Key, chrono::DateTime<Utc>)>,
        action_tasks: &mut JoinSet<()>,
        action_sem: &Arc<Semaphore>,
    ) -> Result<()> {
        let rules = self.rule_index().await?;
        // Per-rule deduplication allows remaining rules to commit if one fails.
        let mut first_error = None;
        for rule in rules.matching(&event.name) {
            let auto = &rule.auto;
            match &rule.trigger {
                TriggerSpec::Reactive {
                    event_name_prefix,
                    resource_kind,
                    resource_id,
                    threshold,
                    within_ms,
                    group_by_resource,
                } => {
                    if !matches_prefix(event_name_prefix, &event.name)
                        || !matches_resource(
                            resource_kind.as_deref(),
                            resource_id.as_deref(),
                            event,
                        )
                    {
                        continue;
                    }
                    if let Err(err) = self
                        .evaluate_reactive(
                            auto,
                            event,
                            rule.actions.clone(),
                            *threshold,
                            *within_ms,
                            *group_by_resource,
                            action_tasks,
                            action_sem,
                        )
                        .await
                    {
                        tracing::warn!(automation_id = %auto.id, error = %err, "reactive automation evaluation failed");
                        first_error.get_or_insert(err);
                    }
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
                    if let Err(err) = self
                        .evaluate_proactive_event(
                            auto,
                            event,
                            after_event_prefix,
                            expect_event_prefix,
                            *within_ms,
                            delay_queue,
                            active_keys,
                        )
                        .await
                    {
                        tracing::warn!(automation_id = %auto.id, error = %err, "proactive automation evaluation failed");
                        first_error.get_or_insert(err);
                    }
                }
            }
        }

        first_error.map_or(Ok(()), Err)
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_reactive(
        &self,
        auto: &Automation,
        event: &Event,
        actions: Vec<ActionSpec>,
        threshold: i64,
        within_ms: u64,
        group_by_resource: bool,
        action_tasks: &mut JoinSet<()>,
        action_sem: &Arc<Semaphore>,
    ) -> Result<()> {
        let bucket_key = if group_by_resource {
            format!("reactive:{}", event.resource_id)
        } else {
            "reactive:global".to_string()
        };
        let now = now_utc();
        let (window_end, _) = compute_window_end(now, within_ms)?;

        let event_id_str = event.id.to_string();
        let ctx = ActionContext {
            automation_id: auto.id,
            automation_name: auto.name.clone(),
            trigger_kind: "reactive".to_string(),
            reason: format!("event `{}` reached threshold {threshold}", event.name),
            resource_id: event.resource_id.clone(),
            resource_kind: event.resource_kind.clone(),
            event: Some(event.clone()),
            triggered_at: now,
        };
        let jobs = if self.durable {
            crate::jobs::prepare(&ctx, &actions)?
        } else {
            vec![]
        };
        let fired = self
            .storage
            .automations()
            .record_reactive_with_actions(
                auto.id,
                &bucket_key,
                &event_id_str,
                now,
                window_end,
                threshold,
                EVENT_DEDUP_RETENTION_SECS,
                &jobs,
            )
            .await?;
        if fired {
            self.after_trigger(actions, ctx, action_tasks, action_sem)
                .await;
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
        active_keys: &mut HashMap<(AutomationId, String), (Key, chrono::DateTime<Utc>)>,
    ) -> Result<()> {
        let bucket_key = format!("{PROACTIVE_PREFIX}{}", event.resource_id);
        let map_key = (auto.id, bucket_key.clone());
        let is_expect = matches_prefix(expect_event_prefix, &event.name);
        let is_after = !is_expect && matches_prefix(after_event_prefix, &event.name);
        if !is_expect && !is_after {
            return Ok(());
        }
        let now = now_utc();
        let window_end = if is_after {
            Some(compute_window_end(now, within_ms)?.0)
        } else {
            None
        };
        let applied = self
            .storage
            .automations()
            .record_proactive_event(
                auto.id,
                &bucket_key,
                &event.id.to_string(),
                now,
                window_end,
                EVENT_DEDUP_RETENTION_SECS,
            )
            .await?;
        if !applied {
            return Ok(());
        }

        // Keep the local timer intact if the durable change failed or was a duplicate.
        if let Some((old_key, _)) = active_keys.remove(&map_key) {
            delay_queue.remove(&old_key);
        }
        if let Some(end) = window_end {
            let remaining = (end - now_utc()).to_std().unwrap_or(Duration::ZERO);
            let dq_key = delay_queue.insert(map_key.clone(), remaining);
            active_keys.insert(map_key, (dq_key, end));
        }

        Ok(())
    }

    async fn handle_proactive_expiry(
        &self,
        (automation_id, bucket_key): (AutomationId, String),
        delay_queue: &mut DelayQueue<(AutomationId, String)>,
        active_keys: &mut HashMap<(AutomationId, String), (Key, chrono::DateTime<Utc>)>,
        action_tasks: &mut JoinSet<()>,
        action_sem: &Arc<Semaphore>,
    ) -> Result<()> {
        let map_key = (automation_id, bucket_key.clone());
        active_keys.remove(&map_key);

        let auto = match self
            .storage
            .automations()
            .get_automation(automation_id)
            .await
        {
            Ok(a) if a.enabled => a,
            Ok(_) | Err(RustflowError::NotFound { .. }) => {
                let _ = self
                    .storage
                    .automations()
                    .delete_bucket(automation_id, &bucket_key)
                    .await;
                return Ok(());
            }
            Err(err) => {
                tracing::warn!(
                    automation_id = %automation_id,
                    bucket_key = %bucket_key,
                    error = %err,
                    "transient error loading proactive automation; re-scheduling retry"
                );
                let dq_key = delay_queue.insert(map_key.clone(), PROACTIVE_RETRY_DELAY);
                active_keys.insert(map_key, (dq_key, now_utc() + chrono::Duration::seconds(5)));
                return Ok(());
            }
        };

        let resource_kind = match serde_json::from_value::<TriggerSpec>(auto.trigger_spec.clone()) {
            Ok(TriggerSpec::Proactive { resource_kind, .. }) => {
                resource_kind.unwrap_or_else(|| "unknown".to_string())
            }
            Ok(TriggerSpec::Reactive { .. }) | Err(_) => {
                let _ = self
                    .storage
                    .automations()
                    .delete_bucket(automation_id, &bucket_key)
                    .await;
                return Ok(());
            }
        };

        let now = now_utc();
        let actions: Vec<ActionSpec> = serde_json::from_value(auto.actions_spec.clone())
            .map_err(|e| RustflowError::Serialization(e.to_string()))?;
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
        let jobs = if self.durable {
            crate::jobs::prepare(&ctx, &actions)?
        } else {
            vec![]
        };
        if self
            .storage
            .automations()
            .fire_due_with_actions(automation_id, &bucket_key, now, &jobs)
            .await?
        {
            self.after_trigger(actions, ctx, action_tasks, action_sem)
                .await;
        }
        Ok(())
    }

    async fn after_trigger(
        &self,
        actions: Vec<ActionSpec>,
        ctx: ActionContext,
        action_tasks: &mut JoinSet<()>,
        action_sem: &Arc<Semaphore>,
    ) {
        if self.durable {
            if let Some(hook) = &self.on_triggered {
                hook();
            }
        } else {
            self.spawn_actions(actions, ctx, action_tasks, action_sem)
                .await;
        }
    }

    async fn spawn_actions(
        &self,
        actions: Vec<ActionSpec>,
        ctx: ActionContext,
        action_tasks: &mut JoinSet<()>,
        action_sem: &Arc<Semaphore>,
    ) {
        while action_tasks.try_join_next().is_some() {}
        // The trigger has already been committed. A redelivery cannot recover a
        // discarded action, so wait for a slot before acknowledging this event.
        if action_tasks.len() >= MAX_QUEUED_ACTION_TASKS {
            tracing::debug!(
                automation = %ctx.automation_name,
                queued = action_tasks.len(),
                "waiting for an automation action slot"
            );
            action_tasks.join_next().await;
        }
        let executor = self.executor.clone();
        let on_triggered = self.on_triggered.clone();
        let sem = action_sem.clone();
        action_tasks.spawn(async move {
            let _permit = match sem.acquire_owned().await {
                Ok(p) => p,
                Err(_) => return,
            };
            if let Some(ref hook) = on_triggered {
                hook();
            }
            for action in &actions {
                if let Err(err) = executor.execute(action, &ctx).await {
                    tracing::warn!(
                        automation = %ctx.automation_name,
                        trigger = %ctx.trigger_kind,
                        error = %err,
                        "automation action execution failed"
                    );
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use rustflow_core::{AutomationBucket, EventId, UpsertAutomation};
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
    async fn index_refreshes_between_events_and_preserves_order_for_overlapping_prefixes() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
        let engine = AutomationEngine::new(
            storage.clone(),
            Arc::new(InMemoryBroker::new(16)),
            Arc::new(RecordingExecutor::default()),
        );
        let empty = engine.rule_index().await.unwrap();
        assert_eq!(empty.matching("订单.已发送").count(), 0);
        let mut cmd = UpsertAutomation {
            name: "overlap".into(),
            enabled: true,
            trigger: TriggerSpec::Proactive {
                after_event_prefix: "订单".into(),
                expect_event_prefix: "订单.".into(),
                resource_kind: None,
                within_ms: 1000,
            },
            actions: vec![ActionSpec::LogAlert {
                level: "info".into(),
                message: "ok".into(),
            }],
        };
        let a = storage
            .automations()
            .upsert_automation(cmd.clone())
            .await
            .unwrap();
        cmd.name = "wildcard".into();
        cmd.trigger = TriggerSpec::Reactive {
            event_name_prefix: "*".into(),
            resource_kind: None,
            resource_id: None,
            threshold: 1,
            within_ms: 1000,
            group_by_resource: false,
        };
        let b = storage
            .automations()
            .upsert_automation(cmd.clone())
            .await
            .unwrap();
        let full = engine.rule_index().await.unwrap();
        assert!(Arc::ptr_eq(&full, &engine.rule_index().await.unwrap()));
        assert_eq!(
            full.matching("订单.已发送")
                .map(|r| r.auto.id)
                .collect::<Vec<_>>(),
            vec![a.id, b.id]
        );
        assert_eq!(full.matching("other").count(), 1);
        cmd.enabled = false;
        storage.automations().upsert_automation(cmd).await.unwrap();
        assert_eq!(
            engine.rule_index().await.unwrap().matching("other").count(),
            0
        );
        storage.automations().delete_automation(a.id).await.unwrap();
        assert_eq!(
            engine
                .rule_index()
                .await
                .unwrap()
                .matching("订单.已发送")
                .count(),
            0
        );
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

    #[tokio::test]
    async fn proactive_skips_extended_window_and_retyped_automation() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let broker = Arc::new(InMemoryBroker::new(16));
        let recorder = Arc::new(RecordingExecutor::default());
        let engine = AutomationEngine::new(storage.clone(), broker, recorder.clone());
        let mut delay_queue = DelayQueue::new();
        let mut active_keys = HashMap::new();
        let mut tasks = JoinSet::new();
        let sem = Arc::new(Semaphore::new(4));

        // 1. Extended window_end in DB prevents premature firing.
        let auto1 = storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "extended-sla".to_string(),
                enabled: true,
                trigger: TriggerSpec::Proactive {
                    after_event_prefix: "a.".to_string(),
                    expect_event_prefix: "b.".to_string(),
                    resource_kind: Some("flow_run".to_string()),
                    within_ms: 5_000,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "warn".to_string(),
                    message: "should-not-fire".to_string(),
                }],
            })
            .await
            .unwrap();
        let now = now_utc();
        storage
            .automations()
            .upsert_bucket(&AutomationBucket {
                automation_id: auto1.id,
                bucket_key: "proactive:r1".to_string(),
                count: 1,
                window_start: now,
                window_end: now + ChronoDuration::seconds(30),
                triggered_at: None,
            })
            .await
            .unwrap();
        engine
            .handle_proactive_expiry(
                (auto1.id, "proactive:r1".to_string()),
                &mut delay_queue,
                &mut active_keys,
                &mut tasks,
                &sem,
            )
            .await
            .unwrap();

        // 2. Retyped proactive -> reactive automation must not fire old proactive bucket.
        let auto2 = storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "retyped-auto".to_string(),
                enabled: true,
                trigger: TriggerSpec::Reactive {
                    event_name_prefix: "x.".to_string(),
                    resource_kind: None,
                    resource_id: None,
                    threshold: 1,
                    within_ms: 5_000,
                    group_by_resource: false,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "warn".to_string(),
                    message: "should-not-fire".to_string(),
                }],
            })
            .await
            .unwrap();
        storage
            .automations()
            .upsert_bucket(&AutomationBucket {
                automation_id: auto2.id,
                bucket_key: "proactive:r2".to_string(),
                count: 1,
                window_start: now - ChronoDuration::seconds(10),
                window_end: now - ChronoDuration::seconds(1),
                triggered_at: None,
            })
            .await
            .unwrap();
        engine
            .handle_proactive_expiry(
                (auto2.id, "proactive:r2".to_string()),
                &mut delay_queue,
                &mut active_keys,
                &mut tasks,
                &sem,
            )
            .await
            .unwrap();

        while tasks.join_next().await.is_some() {}
        assert!(recorder.calls.lock().unwrap().is_empty());
        assert!(
            storage
                .automations()
                .get_bucket(auto2.id, "proactive:r2")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn full_action_queue_backpressures_delivery_without_losing_the_trigger() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let exec = Arc::new(RecordingExecutor::default());
        storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "busy".to_string(),
                enabled: true,
                trigger: TriggerSpec::Reactive {
                    event_name_prefix: "job.".to_string(),
                    resource_kind: None,
                    resource_id: None,
                    threshold: 1,
                    within_ms: 60_000,
                    group_by_resource: false,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "info".to_string(),
                    message: "ready".to_string(),
                }],
            })
            .await
            .unwrap();
        let engine =
            AutomationEngine::new(storage, Arc::new(InMemoryBroker::new(32)), exec.clone());
        let mut dq = DelayQueue::new();
        let mut active = HashMap::new();
        let mut tasks = JoinSet::new();
        let sem = Arc::new(Semaphore::new(0));
        for _ in 0..MAX_QUEUED_ACTION_TASKS {
            let gate = sem.clone();
            tasks.spawn(async move {
                let _permit = gate.acquire().await.unwrap();
            });
        }

        let event = mk_event("job.ready", "last", "flow_run");
        {
            let delivery = engine.handle_event(&event, &mut dq, &mut active, &mut tasks, &sem);
            tokio::pin!(delivery);
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut delivery)
                    .await
                    .is_err(),
                "a full queue must not acknowledge the event before accepting the action"
            );
            sem.add_permits(1);
            tokio::time::timeout(Duration::from_secs(5), delivery)
                .await
                .unwrap()
                .unwrap();
        }
        assert!(tasks.len() <= MAX_QUEUED_ACTION_TASKS);
        // Replaying the same delivery must not enqueue a second copy.
        engine
            .handle_event(&event, &mut dq, &mut active, &mut tasks, &sem)
            .await
            .unwrap();
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        let calls = exec.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].event.as_ref().unwrap().id, event.id);
    }

    #[tokio::test]
    async fn slow_action_does_not_block_proactive_disarm() {
        #[derive(Debug, Default)]
        struct SlowExecutor {
            calls: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl ActionExecutor for SlowExecutor {
            async fn execute(&self, _action: &ActionSpec, ctx: &ActionContext) -> Result<()> {
                if ctx.automation_name == "slow-reactive" {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                self.calls.lock().unwrap().push(ctx.automation_name.clone());
                Ok(())
            }
        }

        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let broker = Arc::new(InMemoryBroker::new(64));
        let exec = Arc::new(SlowExecutor::default());

        storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "slow-reactive".to_string(),
                enabled: true,
                trigger: TriggerSpec::Reactive {
                    event_name_prefix: "job.started".to_string(),
                    resource_kind: None,
                    resource_id: None,
                    threshold: 1,
                    within_ms: 5_000,
                    group_by_resource: true,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "info".to_string(),
                    message: "slow".to_string(),
                }],
            })
            .await
            .unwrap();
        storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "fast-sla".to_string(),
                enabled: true,
                trigger: TriggerSpec::Proactive {
                    after_event_prefix: "job.started".to_string(),
                    expect_event_prefix: "job.finished".to_string(),
                    resource_kind: None,
                    within_ms: 150,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "error".to_string(),
                    message: "false-positive".to_string(),
                }],
            })
            .await
            .unwrap();

        let shutdown = CancellationToken::new();
        let engine = AutomationEngine::new(storage, broker.clone(), exec.clone());
        let handle = tokio::spawn(engine.run(shutdown.child_token()));
        tokio::time::sleep(Duration::from_millis(20)).await;

        broker
            .publish(mk_event("job.started", "j1", "job"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        broker
            .publish(mk_event("job.finished", "j1", "job"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;

        shutdown.cancel();
        handle.await.unwrap().unwrap();
        let calls = exec.calls.lock().unwrap().clone();
        assert_eq!(calls, vec!["slow-reactive".to_string()]);
    }

    #[test]
    fn compute_window_end_clamps_extreme_within_ms() {
        let now = now_utc();
        let (end, dur) = compute_window_end(now, u64::MAX).expect("clamped");
        assert!(end > now);
        assert_eq!(dur, Duration::from_millis(MAX_TRIGGER_WITHIN_MS));
    }

    #[tokio::test]
    async fn proactive_expiry_deletes_bucket_when_automation_disabled() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let broker = Arc::new(InMemoryBroker::new(16));
        let exec = Arc::new(RecordingExecutor::default());

        let auto = storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "disabled-proactive".to_string(),
                enabled: false,
                trigger: TriggerSpec::Proactive {
                    after_event_prefix: "job.started".to_string(),
                    expect_event_prefix: "job.finished".to_string(),
                    resource_kind: Some("job".to_string()),
                    within_ms: 100,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "warn".to_string(),
                    message: "should not fire".to_string(),
                }],
            })
            .await
            .unwrap();

        let now = now_utc();
        let bucket_key = format!("{PROACTIVE_PREFIX}job-1");
        storage
            .automations()
            .upsert_bucket(&AutomationBucket {
                automation_id: auto.id,
                bucket_key: bucket_key.clone(),
                count: 1,
                window_start: now - ChronoDuration::seconds(5),
                window_end: now - ChronoDuration::seconds(1),
                triggered_at: None,
            })
            .await
            .unwrap();

        let engine = AutomationEngine::new(storage.clone(), broker, exec.clone());
        let mut delay_queue = DelayQueue::new();
        let mut active_keys = HashMap::new();
        let mut tasks = JoinSet::new();
        let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_ACTIONS));

        engine
            .handle_proactive_expiry(
                (auto.id, bucket_key.clone()),
                &mut delay_queue,
                &mut active_keys,
                &mut tasks,
                &sem,
            )
            .await
            .unwrap();

        assert!(exec.calls.lock().unwrap().is_empty());
        assert!(
            storage
                .automations()
                .get_bucket(auto.id, &bucket_key)
                .await
                .unwrap()
                .is_none(),
            "expired bucket for disabled automation must be deleted"
        );
    }

    #[tokio::test]
    async fn duplicate_event_id_does_not_double_count_or_double_fire() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let broker: Arc<dyn EventBroker> = Arc::new(InMemoryBroker::new(32));
        let exec = Arc::new(RecordingExecutor::default());

        let _auto1 = storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "dedup-t1".to_string(),
                enabled: true,
                trigger: TriggerSpec::Reactive {
                    event_name_prefix: "dup.".to_string(),
                    resource_kind: None,
                    resource_id: None,
                    threshold: 1,
                    within_ms: 60_000,
                    group_by_resource: false,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "info".to_string(),
                    message: "t1".to_string(),
                }],
            })
            .await
            .unwrap();
        let _auto2 = storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "dedup-t2".to_string(),
                enabled: true,
                trigger: TriggerSpec::Reactive {
                    event_name_prefix: "dup.".to_string(),
                    resource_kind: None,
                    resource_id: None,
                    threshold: 2,
                    within_ms: 60_000,
                    group_by_resource: false,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "info".to_string(),
                    message: "t2".to_string(),
                }],
            })
            .await
            .unwrap();

        let engine = AutomationEngine::new(storage, broker, exec.clone());
        let mut dq = DelayQueue::new();
        let mut active = HashMap::new();
        let mut tasks = JoinSet::new();
        let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_ACTIONS));

        let ev1 = mk_event("dup.hit", "res-1", "flow_run");
        engine
            .handle_event(&ev1, &mut dq, &mut active, &mut tasks, &sem)
            .await
            .unwrap();
        // Re-deliver identical EventId: t1 must NOT refire and t2 must stay at count=1.
        engine
            .handle_event(&ev1, &mut dq, &mut active, &mut tasks, &sem)
            .await
            .unwrap();
        while tasks.join_next().await.is_some() {}
        assert_eq!(exec.calls.lock().unwrap().len(), 1);

        let ev2 = mk_event("dup.hit", "res-1", "flow_run");
        engine
            .handle_event(&ev2, &mut dq, &mut active, &mut tasks, &sem)
            .await
            .unwrap();
        while tasks.join_next().await.is_some() {}
        // Now t1 fires once for ev2 and t2 reaches threshold=2 for the first time (total = 3).
        assert_eq!(exec.calls.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn engine_resubscribes_after_broker_stream_closes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::mpsc;
        use tokio_stream::wrappers::ReceiverStream;

        #[derive(Debug)]
        struct ReconnectingBroker {
            subs: AtomicUsize,
            second_tx: std::sync::Mutex<Option<mpsc::Sender<Event>>>,
        }

        #[async_trait::async_trait]
        impl EventBroker for ReconnectingBroker {
            fn broker_name(&self) -> &'static str {
                "reconnecting-test"
            }
            async fn publish(&self, _event: Event) -> Result<()> {
                Ok(())
            }
            async fn subscribe(&self) -> Result<rustflow_messaging::EventStream> {
                let n = self.subs.fetch_add(1, Ordering::SeqCst);
                let (tx, rx) = mpsc::channel(8);
                if n == 0 {
                    // Close immediately to simulate transient broker disconnect.
                    drop(tx);
                } else {
                    *self.second_tx.lock().unwrap() = Some(tx);
                }
                Ok(Box::pin(ReceiverStream::new(rx)))
            }
        }

        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let broker = Arc::new(ReconnectingBroker {
            subs: AtomicUsize::new(0),
            second_tx: std::sync::Mutex::new(None),
        });
        let exec = Arc::new(RecordingExecutor::default());
        storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "reconn-auto".to_string(),
                enabled: true,
                trigger: TriggerSpec::Reactive {
                    event_name_prefix: "reconn.".to_string(),
                    resource_kind: None,
                    resource_id: None,
                    threshold: 1,
                    within_ms: 60_000,
                    group_by_resource: false,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "info".to_string(),
                    message: "recovered".to_string(),
                }],
            })
            .await
            .unwrap();

        let shutdown = CancellationToken::new();
        let engine = AutomationEngine::new(storage, broker.clone(), exec.clone());
        let run_shutdown = shutdown.clone();
        let task = tokio::spawn(async move {
            engine.run(run_shutdown).await.unwrap();
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let tx2 = loop {
            if let Some(tx) = broker.second_tx.lock().unwrap().take() {
                break tx;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "engine did not resubscribe after stream close"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };

        tx2.send(mk_event("reconn.ok", "r1", "flow_run"))
            .await
            .unwrap();
        let fired = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if !exec.calls.lock().unwrap().is_empty() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        shutdown.cancel();
        let _ = task.await;
        assert!(fired.is_ok(), "engine did not fire event after resubscribe");
    }

    #[tokio::test]
    async fn proactive_redelivered_after_does_not_rearm_and_sweep_prunes_or_shortens_timers() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let broker = Arc::new(InMemoryBroker::new(16));
        let exec = Arc::new(RecordingExecutor::default());
        let auto = storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "pro-dedup-prune".to_string(),
                enabled: true,
                trigger: TriggerSpec::Proactive {
                    after_event_prefix: "job.start".to_string(),
                    expect_event_prefix: "job.done".to_string(),
                    resource_kind: None,
                    within_ms: 60_000,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "warn".to_string(),
                    message: "timeout".to_string(),
                }],
            })
            .await
            .unwrap();

        let engine = AutomationEngine::new(storage.clone(), broker, exec);
        let mut dq = DelayQueue::new();
        let mut active = HashMap::new();
        let mut tasks = JoinSet::new();
        let sem = Arc::new(Semaphore::new(4));

        let ev_start = mk_event("job.start", "j-99", "job");
        let ev_done = mk_event("job.done", "j-99", "job");
        engine
            .handle_event(&ev_start, &mut dq, &mut active, &mut tasks, &sem)
            .await
            .unwrap();
        assert_eq!(active.len(), 1);
        engine
            .handle_event(&ev_done, &mut dq, &mut active, &mut tasks, &sem)
            .await
            .unwrap();
        assert!(active.is_empty());
        // Re-delivering original start event must NOT re-arm bucket!
        engine
            .handle_event(&ev_start, &mut dq, &mut active, &mut tasks, &sem)
            .await
            .unwrap();
        assert!(active.is_empty());

        // Arm a bucket, shorten its window_end in DB, verify sweep updates deadline; delete in DB, verify sweep prunes.
        let ev_start2 = mk_event("job.start", "j-100", "job");
        engine
            .handle_event(&ev_start2, &mut dq, &mut active, &mut tasks, &sem)
            .await
            .unwrap();
        let map_key = (auto.id, format!("{PROACTIVE_PREFIX}j-100"));
        let shortened = now_utc() + ChronoDuration::seconds(2);
        storage
            .automations()
            .upsert_bucket(&AutomationBucket {
                automation_id: auto.id,
                bucket_key: map_key.1.clone(),
                count: 1,
                window_start: now_utc(),
                window_end: shortened,
                triggered_at: None,
            })
            .await
            .unwrap();
        let updated = engine
            .recover_missing_pending_buckets(&mut dq, &mut active)
            .await
            .unwrap();
        assert_eq!(updated, 1);
        assert_eq!(active.get(&map_key).unwrap().1, shortened);

        storage
            .automations()
            .delete_bucket(auto.id, &map_key.1)
            .await
            .unwrap();
        engine
            .recover_missing_pending_buckets(&mut dq, &mut active)
            .await
            .unwrap();
        assert!(active.is_empty());
    }

    #[tokio::test]
    async fn engine_acks_only_after_all_matching_bucket_updates_commit() {
        use rustflow_messaging::EventDelivery;
        use sqlx::Connection;
        use tokio::sync::mpsc;
        use tokio_stream::wrappers::ReceiverStream;

        #[derive(Debug)]
        struct AckBroker {
            tx: std::sync::Mutex<Option<mpsc::Sender<rustflow_messaging::EventDelivery>>>,
        }

        #[async_trait::async_trait]
        impl EventBroker for AckBroker {
            fn broker_name(&self) -> &'static str {
                "ack-test"
            }
            async fn publish(&self, _event: Event) -> Result<()> {
                Ok(())
            }
            async fn subscribe(&self) -> Result<rustflow_messaging::EventStream> {
                let (_tx, rx) = mpsc::channel(4);
                Ok(Box::pin(ReceiverStream::new(rx)))
            }
            async fn subscribe_group_ack(
                &self,
                _group: &str,
            ) -> Result<rustflow_messaging::DeliveryStream> {
                let (tx, rx) = mpsc::channel(8);
                *self.tx.lock().unwrap() = Some(tx);
                Ok(Box::pin(ReceiverStream::new(rx)))
            }
        }

        async fn deliver(tx: &mpsc::Sender<EventDelivery>, event: &Event) -> bool {
            let (ack, done) = tokio::sync::oneshot::channel();
            tx.send(EventDelivery::with_ack(
                event.clone(),
                Box::new(move || {
                    Box::pin(async move {
                        let _ = ack.send(());
                        Ok(())
                    })
                }),
            ))
            .await
            .unwrap();
            // Dropping an unacknowledged delivery closes the channel.
            tokio::time::timeout(Duration::from_secs(3), done)
                .await
                .expect("delivery stalled")
                .is_ok()
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acks.db");
        let storage = Arc::new(SqliteStorage::connect(&path, 2, 5000, true).await.unwrap());
        let mut db = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new().filename(&path),
        )
        .await
        .unwrap();
        let auto = storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "timer".into(),
                enabled: true,
                trigger: TriggerSpec::Proactive {
                    after_event_prefix: "job.start".into(),
                    expect_event_prefix: "job.done".into(),
                    resource_kind: None,
                    within_ms: 60_000,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "warn".into(),
                    message: "overdue".into(),
                }],
            })
            .await
            .unwrap();
        storage
            .automations()
            .upsert_automation(UpsertAutomation {
                name: "immediate".into(),
                enabled: true,
                trigger: TriggerSpec::Reactive {
                    event_name_prefix: "job.start".into(),
                    resource_kind: None,
                    resource_id: None,
                    threshold: 1,
                    within_ms: 60_000,
                    group_by_resource: false,
                },
                actions: vec![ActionSpec::LogAlert {
                    level: "info".into(),
                    message: "started".into(),
                }],
            })
            .await
            .unwrap();
        let broker = Arc::new(AckBroker {
            tx: std::sync::Mutex::new(None),
        });
        let exec = Arc::new(RecordingExecutor::default());
        let shutdown = CancellationToken::new();
        let engine = AutomationEngine::new(storage.clone(), broker.clone(), exec.clone());
        let run_shutdown = shutdown.clone();
        let task = tokio::spawn(async move {
            engine.run(run_shutdown).await.unwrap();
        });

        let tx = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(t) = broker.tx.lock().unwrap().take() {
                    break t;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let start = mk_event("job.start", "r1", "job");
        let done = mk_event("job.done", "r1", "job");
        let key = "proactive:r1";
        // Force a real database failure after the dedup insert.
        sqlx::query(
            "CREATE TRIGGER fail_arm BEFORE INSERT ON automation_buckets
            WHEN NEW.bucket_key = 'proactive:r1' BEGIN SELECT RAISE(ABORT, 'arm failed'); END",
        )
        .execute(&mut db)
        .await
        .unwrap();
        assert!(
            !deliver(&tx, &start).await,
            "must leave failed timer unacknowledged"
        );
        assert!(
            storage
                .automations()
                .get_bucket(auto.id, key)
                .await
                .unwrap()
                .is_none()
        );
        sqlx::query("DROP TRIGGER fail_arm")
            .execute(&mut db)
            .await
            .unwrap();
        assert!(deliver(&tx, &start).await);
        assert!(
            storage
                .automations()
                .get_bucket(auto.id, key)
                .await
                .unwrap()
                .is_some()
        );

        sqlx::query(
            "CREATE TRIGGER fail_disarm BEFORE DELETE ON automation_buckets
            BEGIN SELECT RAISE(ABORT, 'disarm failed'); END",
        )
        .execute(&mut db)
        .await
        .unwrap();
        assert!(!deliver(&tx, &done).await);
        assert!(
            storage
                .automations()
                .get_bucket(auto.id, key)
                .await
                .unwrap()
                .is_some()
        );
        sqlx::query("DROP TRIGGER fail_disarm")
            .execute(&mut db)
            .await
            .unwrap();
        assert!(deliver(&tx, &done).await);
        assert!(deliver(&tx, &start).await);
        assert!(
            storage
                .automations()
                .get_bucket(auto.id, key)
                .await
                .unwrap()
                .is_none()
        );

        shutdown.cancel();
        task.await.unwrap();
        assert_eq!(
            exec.calls.lock().unwrap().len(),
            1,
            "retry repeated a successful rule"
        );
    }
}
