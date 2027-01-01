use std::str::FromStr;

use async_trait::async_trait;
use rustflow_core::{
    ApplyTaskRunState, CreateTaskRun, FlowRunId, Result, RunKind, RustflowError, StateTransitionId,
    StateType, TaskRun, TaskRunId, now_utc,
};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{
    decode_json, decode_ts, decode_uuid, encode_json, encode_ts, encode_uuid, map_sqlx_err,
};
use crate::traits::TaskRunRepo;

fn decode_upstream_ids(raw: &str) -> Result<Vec<TaskRunId>> {
    let strings: Vec<String> = serde_json::from_str(raw).map_err(|err| {
        RustflowError::Serialization(format!(
            "invalid task_runs.upstream_task_run_ids_json: {err}"
        ))
    })?;
    strings
        .into_iter()
        .map(|s| decode_uuid(&s, "task_runs.upstream_task_run_ids_json").map(TaskRunId::from_uuid))
        .collect()
}

fn row_to_task_run(row: &SqliteRow) -> Result<TaskRun> {
    let state_type_raw: String = row.get("state_type");
    let start_raw: Option<i64> = row.get("start_time");
    let end_raw: Option<i64> = row.get("end_time");
    let upstream_raw: String = row.get("upstream_task_run_ids_json");

    Ok(TaskRun {
        id: TaskRunId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "task_runs.id")?),
        flow_run_id: FlowRunId::from_uuid(decode_uuid(
            &row.get::<String, _>("flow_run_id"),
            "task_runs.flow_run_id",
        )?),
        task_key: row.get("task_key"),
        name: row.get("name"),
        cache_key: row.get("cache_key"),
        upstream_task_run_ids: decode_upstream_ids(&upstream_raw)?,
        state_type: StateType::from_str(&state_type_raw)?,
        state_name: row.get("state_name"),
        state_message: row.get("state_message"),
        state_data_ref: row.get("state_data_ref"),
        state_details: decode_json(
            &row.get::<String, _>("state_details_json"),
            "task_runs.state_details_json",
        )?,
        attempt: row.get("attempt"),
        start_time: start_raw
            .map(|v| decode_ts(v, "task_runs.start_time"))
            .transpose()?,
        end_time: end_raw
            .map(|v| decode_ts(v, "task_runs.end_time"))
            .transpose()?,
        version: row.get("version"),
        created_at: decode_ts(row.get("created_at"), "task_runs.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "task_runs.updated_at")?,
    })
}

#[async_trait]
impl TaskRunRepo for SqliteStorage {
    async fn create_task_run(&self, cmd: CreateTaskRun) -> Result<TaskRun> {
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let now = encode_ts(now_utc());
        let id_str = encode_uuid(TaskRunId::new().into_uuid());
        let details_json = encode_json(&cmd.initial_state.details)?;
        let upstream_strings: Vec<String> = cmd
            .upstream_task_run_ids
            .iter()
            .map(ToString::to_string)
            .collect();
        let upstream_json = serde_json::to_string(&upstream_strings)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let start_time = (cmd.initial_state.state_type == StateType::Running).then_some(now);
        let end_time = cmd.initial_state.state_type.is_terminal().then_some(now);

        let row = sqlx::query(
            r#"
            INSERT INTO task_runs (
                id, flow_run_id, task_key, name, cache_key, upstream_task_run_ids_json, state_type, state_name, state_message,
                state_data_ref, state_details_json, attempt, start_time, end_time, version, created_at, updated_at
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, 1, ?15, ?15)
            RETURNING
                id, flow_run_id, task_key, name, cache_key, upstream_task_run_ids_json, state_type, state_name, state_message,
                state_data_ref, state_details_json, attempt, start_time, end_time, version, created_at, updated_at
            "#,
        )
        .bind(&id_str)
        .bind(encode_uuid(cmd.flow_run_id.into_uuid()))
        .bind(&cmd.task_key)
        .bind(&cmd.name)
        .bind(&cmd.cache_key)
        .bind(&upstream_json)
        .bind(cmd.initial_state.state_type.as_str())
        .bind(&cmd.initial_state.name)
        .bind(&cmd.initial_state.message)
        .bind(&cmd.initial_state.data_ref)
        .bind(&details_json)
        .bind(cmd.attempt)
        .bind(start_time)
        .bind(end_time)
        .bind(now)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        sqlx::query(
            r#"
            INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details_json, occurred_at)
            VALUES (?1, ?2, ?3, NULL, ?4, ?5, ?6, ?7, ?8)
            "#,
        )
        .bind(encode_uuid(StateTransitionId::new().into_uuid()))
        .bind(RunKind::Task.as_str())
        .bind(&id_str)
        .bind(cmd.initial_state.state_type.as_str())
        .bind(&cmd.initial_state.name)
        .bind(&cmd.initial_state.message)
        .bind(&details_json)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        row_to_task_run(&row)
    }

    async fn get_task_run(&self, id: TaskRunId) -> Result<TaskRun> {
        let row = sqlx::query(
            r#"
            SELECT
                id, flow_run_id, task_key, name, cache_key, upstream_task_run_ids_json, state_type, state_name, state_message,
                state_data_ref, state_details_json, attempt, start_time, end_time, version, created_at, updated_at
            FROM task_runs
            WHERE id = ?1
            "#,
        )
        .bind(encode_uuid(id.into_uuid()))
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        match row {
            Some(row) => row_to_task_run(&row),
            None => Err(RustflowError::NotFound {
                entity: "task_run",
                id: id.to_string(),
            }),
        }
    }

    async fn list_task_runs_by_flow_run(&self, flow_run_id: FlowRunId) -> Result<Vec<TaskRun>> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, flow_run_id, task_key, name, cache_key, upstream_task_run_ids_json, state_type, state_name, state_message,
                state_data_ref, state_details_json, attempt, start_time, end_time, version, created_at, updated_at
            FROM task_runs
            WHERE flow_run_id = ?1
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(encode_uuid(flow_run_id.into_uuid()))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_task_run).collect()
    }

    async fn apply_task_run_state(&self, cmd: ApplyTaskRunState) -> Result<TaskRun> {
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let id_str = encode_uuid(cmd.task_run_id.into_uuid());

        let current = sqlx::query(
            "SELECT state_type, version, start_time, end_time FROM task_runs WHERE id = ?1",
        )
        .bind(&id_str)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let Some(current) = current else {
            return Err(RustflowError::NotFound {
                entity: "task_run",
                id: cmd.task_run_id.to_string(),
            });
        };

        let actual_version: i64 = current.get("version");
        if actual_version != cmd.expected_version {
            return Err(RustflowError::VersionMismatch {
                entity: "task_run",
                id: cmd.task_run_id.to_string(),
                expected: cmd.expected_version,
                actual: actual_version,
            });
        }

        let from_state_raw: String = current.get("state_type");
        let existing_start: Option<i64> = current.get("start_time");
        let existing_end: Option<i64> = current.get("end_time");

        let now = encode_ts(now_utc());
        let details_json = encode_json(&cmd.state.details)?;
        let start_time =
            existing_start.or_else(|| (cmd.state.state_type == StateType::Running).then_some(now));
        let end_time = if cmd.state.state_type.is_terminal() {
            existing_end.or(Some(now))
        } else {
            existing_end
        };

        let updated = sqlx::query(
            r#"
            UPDATE task_runs
            SET state_type = ?1,
                state_name = ?2,
                state_message = ?3,
                state_data_ref = COALESCE(?4, state_data_ref),
                state_details_json = ?5,
                attempt = COALESCE(?6, attempt),
                start_time = ?7,
                end_time = ?8,
                version = version + 1,
                updated_at = ?9
            WHERE id = ?10 AND version = ?11
            RETURNING
                id, flow_run_id, task_key, name, cache_key, upstream_task_run_ids_json, state_type, state_name, state_message,
                state_data_ref, state_details_json, attempt, start_time, end_time, version, created_at, updated_at
            "#,
        )
        .bind(cmd.state.state_type.as_str())
        .bind(&cmd.state.name)
        .bind(&cmd.state.message)
        .bind(&cmd.state.data_ref)
        .bind(&details_json)
        .bind(cmd.attempt)
        .bind(start_time)
        .bind(end_time)
        .bind(now)
        .bind(&id_str)
        .bind(cmd.expected_version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let Some(updated) = updated else {
            return Err(RustflowError::VersionMismatch {
                entity: "task_run",
                id: cmd.task_run_id.to_string(),
                expected: cmd.expected_version,
                actual: actual_version,
            });
        };

        sqlx::query(
            r#"
            INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details_json, occurred_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
            "#,
        )
        .bind(encode_uuid(StateTransitionId::new().into_uuid()))
        .bind(RunKind::Task.as_str())
        .bind(&id_str)
        .bind(from_state_raw)
        .bind(cmd.state.state_type.as_str())
        .bind(&cmd.state.name)
        .bind(cmd.reason.as_deref().or(cmd.state.message.as_deref()))
        .bind(&details_json)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let run = row_to_task_run(&updated)?;
        super::events::insert_event(&mut tx, &crate::delivery::task_event(&run)).await?;
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(run)
    }

    async fn find_completed_task_by_cache_key(&self, cache_key: &str) -> Result<Option<TaskRun>> {
        let row = sqlx::query(
            r#"
            SELECT
                id, flow_run_id, task_key, name, cache_key, upstream_task_run_ids_json, state_type, state_name, state_message,
                state_data_ref, state_details_json, attempt, start_time, end_time, version, created_at, updated_at
            FROM task_runs
            WHERE cache_key = ?1 AND state_type = 'completed'
            ORDER BY COALESCE(end_time, updated_at) DESC, created_at DESC, id DESC
            LIMIT 1
            "#,
        )
        .bind(cache_key)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_task_run).transpose()
    }
}
