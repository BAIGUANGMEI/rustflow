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
