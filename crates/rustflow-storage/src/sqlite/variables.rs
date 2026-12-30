use async_trait::async_trait;
use rustflow_core::{Pagination, Result, RustflowError, UpsertVariable, Variable, now_utc};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{decode_json, decode_ts, encode_json, encode_ts, map_sqlx_err};
use crate::traits::VariableRepo;

fn row_to_variable(row: &SqliteRow) -> Result<Variable> {
    Ok(Variable {
        key: row.get("key"),
        value: decode_json(&row.get::<String, _>("value_json"), "variables.value_json")?,
        is_secret: row.get::<i64, _>("is_secret") != 0,
        description: row.get("description"),
        created_at: decode_ts(row.get("created_at"), "variables.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "variables.updated_at")?,
    })
}

#[async_trait]
impl VariableRepo for SqliteStorage {
    async fn upsert_variable(&self, cmd: UpsertVariable) -> Result<Variable> {
        if cmd.key.trim().is_empty() {
            return Err(RustflowError::InvalidInput(
                "variable key must not be empty".to_string(),
            ));
        }

        let value_json = encode_json(&cmd.value)?;
        let now = encode_ts(now_utc());

        let row = sqlx::query(
            r#"
            INSERT INTO variables (key, value_json, is_secret, description, created_at, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?5)
            ON CONFLICT (key) DO UPDATE SET
                value_json = excluded.value_json,
                is_secret = excluded.is_secret,
                description = excluded.description,
                updated_at = excluded.updated_at
            RETURNING key, value_json, is_secret, description, created_at, updated_at
            "#,
        )
        .bind(&cmd.key)
        .bind(value_json)
        .bind(i64::from(cmd.is_secret))
        .bind(cmd.description)
        .bind(now)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        row_to_variable(&row)
    }

    async fn get_variable(&self, key: &str) -> Result<Option<Variable>> {
        let row = sqlx::query(
            "SELECT key, value_json, is_secret, description, created_at, updated_at FROM variables WHERE key = ?1",
        )
        .bind(key)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_variable).transpose()
    }

    async fn list_variables(&self, pagination: Pagination) -> Result<Vec<Variable>> {
        let rows = sqlx::query(
            "SELECT key, value_json, is_secret, description, created_at, updated_at FROM variables ORDER BY key ASC LIMIT ?1 OFFSET ?2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_variable).collect()
    }

    async fn delete_variable(&self, key: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM variables WHERE key = ?1")
            .bind(key)
            .execute(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }
}
