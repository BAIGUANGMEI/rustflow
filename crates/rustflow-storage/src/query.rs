//! Shared `sea-query` table and column identifiers for dynamic parameterized queries.

use sea_query::Iden;

/// Old event IDs expire independently for each automation. Validate the
/// duration and the resulting timestamp before issuing a cleanup query.
pub(crate) fn dedup_cutoff(
    now: chrono::DateTime<chrono::Utc>,
    retention_secs: i64,
) -> rustflow_core::Result<chrono::DateTime<chrono::Utc>> {
    chrono::Duration::try_seconds(retention_secs.max(60))
        .and_then(|window| now.checked_sub_signed(window))
        .ok_or_else(|| {
            rustflow_core::RustflowError::InvalidInput(
                "automation dedup retention out of range".to_string(),
            )
        })
}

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
    WorkerId,
    WorkerSessionId,
    OrphanRequeueCount,
    SkipLateExpiration,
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

/// `logs` table columns used by dynamic cross-run search queries.
#[derive(Copy, Clone, Debug, Iden)]
pub enum LogsCol {
    #[iden = "logs"]
    Table,
    Id,
    FlowRunId,
    TaskRunId,
    Level,
    Message,
    LoggerName,
    Timestamp,
}

/// `audit_logs` table columns used by dynamic audit search queries.
#[derive(Copy, Clone, Debug, Iden)]
pub enum AuditLogsCol {
    #[iden = "audit_logs"]
    Table,
    Id,
    Actor,
    Role,
    Workspace,
    Method,
    Path,
    StatusCode,
    ResourceKind,
    ResourceId,
    Detail,
    OccurredAt,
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

/// Escapes SQL `LIKE` metacharacters so substring filters match literally with `ESCAPE '\'`.
pub(crate) fn escape_like_contains(needle: &str) -> String {
    let mut out = String::with_capacity(needle.len() + 2);
    out.push('%');
    for ch in needle.chars() {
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
