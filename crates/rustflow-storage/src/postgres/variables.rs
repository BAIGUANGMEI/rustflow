use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{Pagination, Result, RustflowError, UpsertVariable, Variable, now_utc};
use sqlx::Row;
use sqlx::postgres::PgRow;

use super::{PostgresStorage, map_pg_err};
use crate::traits::VariableRepo;

fn row_to_variable(row: &PgRow) -> Variable {
    Variable {
        key: row.get("key"),
        value: row.get::<serde_json::Value, _>("value"),
        is_secret: row.get("is_secret"),
        description: row.get("description"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    }
}

#[async_trait]
impl VariableRepo for PostgresStorage {
    async fn upsert_variable(&self, cmd: UpsertVariable) -> Result<Variable> {
        if cmd.key.trim().is_empty() {
            return Err(RustflowError::InvalidInput(
                "variable key must not be empty".to_string(),
            ));
        }

        let now = now_utc();

        let row = sqlx::query(
            r#"
            INSERT INTO variables (key, value, is_secret, description, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $5)
            ON CONFLICT (key) DO UPDATE SET
                value = EXCLUDED.value,
                is_secret = EXCLUDED.is_secret,
                description = EXCLUDED.description,
                updated_at = EXCLUDED.updated_at
            RETURNING key, value, is_secret, description, created_at, updated_at
            "#,
        )
        .bind(&cmd.key)
        .bind(&cmd.value)
        .bind(cmd.is_secret)
        .bind(cmd.description)
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(row_to_variable(&row))
    }

    async fn get_variable(&self, key: &str) -> Result<Option<Variable>> {
        let row = sqlx::query(
            "SELECT key, value, is_secret, description, created_at, updated_at FROM variables WHERE key = $1",
        )
        .bind(key)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(row.as_ref().map(row_to_variable))
    }

    async fn list_variables(&self, pagination: Pagination) -> Result<Vec<Variable>> {
        let rows = sqlx::query(
            "SELECT key, value, is_secret, description, created_at, updated_at FROM variables ORDER BY key ASC LIMIT $1 OFFSET $2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(rows.iter().map(row_to_variable).collect())
    }

    async fn delete_variable(&self, key: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM variables WHERE key = $1")
            .bind(key)
            .execute(self.pool())
            .await
            .map_err(map_pg_err)?;
        Ok(res.rows_affected() > 0)
    }
}
