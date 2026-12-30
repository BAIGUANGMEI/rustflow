//! Shared `sea-query` table and column identifiers for dynamic parameterized queries.

use sea_query::Iden;

/// `flow_runs` table columns used by dynamic filters across SQLite and PostgreSQL.
#[derive(Copy, Clone, Debug, Iden)]
pub enum FlowRunsCol {
    #[iden = "flow_runs"]
    Table,
    Id,
    FlowId,
    DeploymentId,
    WorkPoolId,
    WorkQueueId,
    ParentTaskRunId,
    RootFlowRunId,
    Name,
    StateType,
    StateName,
    StateMessage,
    StateDataRef,
    StateDetailsJson,
    StateDetails,
    ParametersJson,
    Parameters,
    IdempotencyKey,
    ScheduledStartTime,
    StartTime,
    EndTime,
    Version,
    CreatedAt,
    UpdatedAt,
}

/// `events` table columns used by dynamic filters across SQLite and PostgreSQL.
#[derive(Copy, Clone, Debug, Iden)]
pub enum EventsCol {
    #[iden = "events"]
    Table,
    Id,
    Name,
    ResourceId,
    ResourceKind,
    PayloadJson,
    Payload,
    OccurredAt,
    ReceivedAt,
}

/// Escapes SQL `LIKE` metacharacters so prefix filters match literally with `ESCAPE '\'`.
pub(crate) fn escape_like_prefix(prefix: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + 1);
    for ch in prefix.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out.push('%');
    out
}
