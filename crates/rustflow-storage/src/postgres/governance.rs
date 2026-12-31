use std::str::FromStr;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    ApiKeyId, ApiKeyRecord, AuditLogEntry, AuditLogFilter, AuditLogId, CreateApiKeyRecord,
    Pagination, Result, Role, RustflowError, UpsertWorkspace, Workspace, now_utc, truncate_micros,
};
use sea_query::{Expr, ExprTrait, Order, PostgresQueryBuilder, Query};
use sea_query_sqlx::SqlxBinder;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::query::AuditLogsCol;
use crate::traits::GovernanceRepo;

fn row_to_workspace(row: &PgRow) -> Workspace {
    Workspace {
        name: row.get("name"),
        description: row.get("description"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    }
}

fn row_to_api_key(row: &PgRow) -> Result<ApiKeyRecord> {
    let role_raw: String = row.get("role");
    Ok(ApiKeyRecord {
        id: ApiKeyId::from_uuid(row.get::<Uuid, _>("id")),
        name: row.get("name"),
        key_prefix: row.get("key_prefix"),
        key_hash: row.get("key_hash"),
        role: Role::from_str(&role_raw)?,
        workspace: row.get("workspace"),
        revoked: row.get("revoked"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        expires_at: row.get::<Option<DateTime<Utc>>, _>("expires_at"),
    })
}

fn row_to_audit(row: &PgRow) -> AuditLogEntry {
    AuditLogEntry {
        id: AuditLogId::from_uuid(row.get::<Uuid, _>("id")),
        actor: row.get("actor"),
        role: row.get("role"),
        workspace: row.get("workspace"),
        method: row.get("method"),
        path: row.get("path"),
        status_code: row.get("status_code"),
        resource_kind: row.get("resource_kind"),
        resource_id: row.get("resource_id"),
        detail: row.get("detail"),
        occurred_at: row.get::<DateTime<Utc>, _>("occurred_at"),
    }
}

#[async_trait]
impl GovernanceRepo for PostgresStorage {
    async fn upsert_workspace(&self, cmd: UpsertWorkspace) -> Result<Workspace> {
        let name = cmd.name.trim();
        if name.is_empty() {
            return Err(RustflowError::InvalidInput(
                "workspace name must not be empty".to_string(),
            ));
        }
        let now = now_utc();
        let row = sqlx::query(
            r#"
            INSERT INTO workspaces (name, description, created_at, updated_at)
            VALUES ($1, $2, $3, $3)
            ON CONFLICT (name) DO UPDATE SET
                description = EXCLUDED.description,
                updated_at = EXCLUDED.updated_at
            RETURNING name, description, created_at, updated_at
            "#,
        )
        .bind(name)
        .bind(&cmd.description)
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;
        Ok(row_to_workspace(&row))
    }

    async fn list_workspaces(&self) -> Result<Vec<Workspace>> {
        let rows = sqlx::query(
            "SELECT name, description, created_at, updated_at FROM workspaces ORDER BY name ASC",
        )
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;
        Ok(rows.iter().map(row_to_workspace).collect())
    }

    async fn delete_workspace(&self, name: &str) -> Result<bool> {
        if name == "default" {
            return Err(RustflowError::InvalidInput(
                "cannot delete the default workspace".to_string(),
            ));
        }
        let res = sqlx::query("DELETE FROM workspaces WHERE name = $1")
            .bind(name)
            .execute(self.pool())
            .await
            .map_err(map_pg_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn create_api_key(&self, cmd: CreateApiKeyRecord) -> Result<ApiKeyRecord> {
        let now = now_utc();
        let id = ApiKeyId::new().into_uuid();
        let row = sqlx::query(
            r#"
            INSERT INTO api_keys (id, name, key_prefix, key_hash, role, workspace, revoked, created_at, expires_at)
            VALUES ($1, $2, $3, $4, $5, $6, FALSE, $7, $8)
            RETURNING id, name, key_prefix, key_hash, role, workspace, revoked, created_at, expires_at
            "#,
        )
        .bind(id)
        .bind(cmd.name.trim())
        .bind(&cmd.key_prefix)
        .bind(&cmd.key_hash)
        .bind(cmd.role.as_str())
        .bind(cmd.workspace.trim())
        .bind(now)
        .bind(cmd.expires_at.map(truncate_micros))
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;
        row_to_api_key(&row)
    }

    async fn list_api_keys(&self) -> Result<Vec<ApiKeyRecord>> {
        let rows = sqlx::query(
            "SELECT id, name, key_prefix, key_hash, role, workspace, revoked, created_at, expires_at FROM api_keys ORDER BY created_at DESC",
        )
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;
        rows.iter().map(row_to_api_key).collect()
    }

    async fn find_api_key_by_hash(&self, key_hash: &str) -> Result<Option<ApiKeyRecord>> {
        let row = sqlx::query(
            "SELECT id, name, key_prefix, key_hash, role, workspace, revoked, created_at, expires_at FROM api_keys WHERE key_hash = $1",
        )
        .bind(key_hash)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;
        row.as_ref().map(row_to_api_key).transpose()
    }

    async fn has_active_api_keys(&self) -> Result<bool> {
        let now = now_utc();
        let row = sqlx::query(
            "SELECT COUNT(1) AS cnt FROM api_keys WHERE revoked = FALSE AND (expires_at IS NULL OR expires_at > $1)",
        )
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;
        Ok(row.get::<i64, _>("cnt") > 0)
    }

    async fn has_any_api_keys(&self) -> Result<bool> {
        let row = sqlx::query("SELECT COUNT(1) AS cnt FROM api_keys")
            .fetch_one(self.pool())
            .await
            .map_err(map_pg_err)?;
        Ok(row.get::<i64, _>("cnt") > 0)
    }

    async fn revoke_api_key(&self, id: ApiKeyId) -> Result<bool> {
        let res = sqlx::query("UPDATE api_keys SET revoked = TRUE WHERE id = $1")
            .bind(id.into_uuid())
            .execute(self.pool())
            .await
            .map_err(map_pg_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn insert_audit_log(&self, entry: &AuditLogEntry) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO audit_logs (id, actor, role, workspace, method, path, status_code, resource_kind, resource_id, detail, occurred_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            "#,
        )
        .bind(entry.id.into_uuid())
        .bind(&entry.actor)
        .bind(&entry.role)
        .bind(&entry.workspace)
        .bind(&entry.method)
        .bind(&entry.path)
        .bind(entry.status_code)
        .bind(&entry.resource_kind)
        .bind(&entry.resource_id)
        .bind(&entry.detail)
        .bind(truncate_micros(entry.occurred_at))
        .execute(self.pool())
        .await
        .map_err(map_pg_err)?;
        Ok(())
    }

    async fn list_audit_logs(
        &self,
        filter: &AuditLogFilter,
        pagination: Pagination,
    ) -> Result<Vec<AuditLogEntry>> {
        let mut stmt = Query::select();
        stmt.columns([
            AuditLogsCol::Id,
            AuditLogsCol::Actor,
            AuditLogsCol::Role,
            AuditLogsCol::Workspace,
            AuditLogsCol::Method,
            AuditLogsCol::Path,
            AuditLogsCol::StatusCode,
            AuditLogsCol::ResourceKind,
            AuditLogsCol::ResourceId,
            AuditLogsCol::Detail,
            AuditLogsCol::OccurredAt,
        ])
        .from(AuditLogsCol::Table);

        if let Some(ref actor) = filter.actor {
            stmt.and_where(Expr::col(AuditLogsCol::Actor).eq(actor.as_str()));
        }
        if let Some(ref ws) = filter.workspace {
            stmt.and_where(Expr::col(AuditLogsCol::Workspace).eq(ws.as_str()));
        }
        if let Some(ref method) = filter.method {
            stmt.and_where(Expr::col(AuditLogsCol::Method).eq(method.to_ascii_uppercase()));
        }
        if let Some(since) = filter.since {
            stmt.and_where(Expr::col(AuditLogsCol::OccurredAt).gte(truncate_micros(since)));
        }
        if let Some(until) = filter.until {
            stmt.and_where(Expr::col(AuditLogsCol::OccurredAt).lte(truncate_micros(until)));
        }

        stmt.order_by(AuditLogsCol::OccurredAt, Order::Desc)
            .order_by(AuditLogsCol::Id, Order::Desc)
            .limit(u64::from(pagination.limit))
            .offset(u64::from(pagination.offset));

        let (sql, values) = stmt.build_sqlx(PostgresQueryBuilder);
        let rows = sqlx::query_with(AssertSqlSafe(sql), values)
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;
        Ok(rows.iter().map(row_to_audit).collect())
    }
}
