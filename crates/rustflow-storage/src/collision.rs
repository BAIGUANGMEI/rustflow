//! Common deployment collision policy for HTTP, scheduler and automation triggers.

use chrono::{DateTime, Utc};
use rustflow_core::{
    CollisionStrategy, Deployment, FlowRun, FlowRunId, Result, RunState, StateType, now_utc,
};

use crate::FlowRunRepo;

/// A scheduled trigger must never cancel work from a later slot. For an
/// already persisted slot, its creation time breaks ties at the same time.
#[derive(Clone, Copy, Debug)]
pub struct ScheduledTrigger {
    pub scheduled_at: DateTime<Utc>,
    pub created_at: Option<DateTime<Utc>>,
}

impl ScheduledTrigger {
    pub(crate) fn can_supersede(self, run: &FlowRun) -> bool {
        let old_ts = run.scheduled_start_time.unwrap_or(run.created_at);
        old_ts < self.scheduled_at
            || (old_ts == self.scheduled_at && self.created_at.is_none_or(|c| run.created_at <= c))
    }
}

/// Only the ID and version are needed for a conditional cancellation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SupersededRun {
    pub id: FlowRunId,
    pub version: i64,
}

/// The caller owns cancellation notifications and persistence of the new run.
#[derive(Debug)]
pub struct DeploymentRunPlan {
    pub initial_state: RunState,
    pub superseded: Vec<SupersededRun>,
}

/// Evaluate the policy once before a manual, automated or scheduled trigger.
/// Worker claims enforce the actual cap atomically, so ordinary enqueue needs no read.
pub async fn plan_deployment_run(
    runs: &dyn FlowRunRepo,
    dep: &Deployment,
    scheduled: Option<ScheduledTrigger>,
) -> Result<DeploymentRunPlan> {
    let scheduled_at = scheduled.map(|s| s.scheduled_at);
    let mut plan = DeploymentRunPlan {
        initial_state: RunState::scheduled(Some(scheduled_at.unwrap_or_else(now_utc))),
        superseded: Vec::new(),
    };
    let Some(limit) = dep.concurrency_limit else {
        return Ok(plan);
    };
    match dep.collision_strategy {
        CollisionStrategy::Enqueue => {}
        CollisionStrategy::CancelNew => {
            if !runs.deployment_at_capacity(dep.id, limit).await? {
                return Ok(plan);
            }
            plan.initial_state = RunState::cancelled().with_message(
                "deployment concurrency limit reached (collision_strategy=cancel_new)",
            );
            plan.initial_state.scheduled_time = scheduled_at;
        }
        CollisionStrategy::CancelOld => {
            plan.superseded = runs.superseded_runs(dep.id, limit, scheduled).await?;
        }
    }
    Ok(plan)
}

pub(crate) fn select_superseded(
    active: Vec<FlowRun>,
    limit: i64,
    scheduled: Option<ScheduledTrigger>,
) -> Vec<SupersededRun> {
    let active: Vec<_> = active
        .into_iter()
        .filter(|r| matches!(r.state_type, StateType::Pending | StateType::Running))
        .collect();
    let retain = usize::try_from(limit.max(1) - 1).unwrap_or(usize::MAX);
    let count = active.len().saturating_sub(retain);
    active
        .into_iter()
        .filter(|run| scheduled.is_none_or(|s| s.can_supersede(run)))
        .take(count)
        .map(|run| SupersededRun {
            id: run.id,
            version: run.version,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SqliteStorage, StorageBackend};
    use rustflow_core::{UpsertDeployment, UpsertFlow};

    #[tokio::test]
    async fn enqueue_and_uncapped_triggers_never_read_active_runs() {
        let storage = SqliteStorage::connect_in_memory(5_000, true).await.unwrap();
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("ns", "simple"))
            .await
            .unwrap();
        let mut dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                concurrency_limit: Some(1),
                ..UpsertDeployment::new(flow.id, "direct")
            })
            .await
            .unwrap();
        // Fail immediately on any unnecessary repository query.
        storage.read_pool().close().await;
        let due = ScheduledTrigger {
            scheduled_at: now_utc(),
            created_at: None,
        };
        let scheduled = plan_deployment_run(storage.flow_runs(), &dep, Some(due))
            .await
            .unwrap();
        assert_eq!(scheduled.initial_state.state_type, StateType::Scheduled);
        assert_eq!(
            scheduled.initial_state.scheduled_time,
            Some(due.scheduled_at)
        );
        assert!(scheduled.superseded.is_empty());

        dep.concurrency_limit = None;
        dep.collision_strategy = CollisionStrategy::CancelOld;
        let manual = plan_deployment_run(storage.flow_runs(), &dep, None)
            .await
            .unwrap();
        assert_eq!(manual.initial_state.state_type, StateType::Scheduled);
        assert!(manual.superseded.is_empty());
    }
}
