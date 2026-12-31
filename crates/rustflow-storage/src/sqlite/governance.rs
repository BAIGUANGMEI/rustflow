use std::str::FromStr;

use async_trait::async_trait;
use rustflow_core::{
    ApiKeyId, ApiKeyRecord, AuditLogEntry, AuditLogFilter, AuditLogId, CreateApiKeyRecord,
    Pagination, Result, Role, RustflowError, UpsertWorkspace, Workspace, now_utc,
};
use sea_query::{Expr, ExprTrait, Order, Query, SqliteQueryBuilder};
use sea_query_sqlx::SqlxBinder;
use sqlx::sqlite::SqliteRow;
use sqlx::{AssertSqlSafe, Row};

use super::SqliteStorage;
use super::codec::{decode_ts, decode_uuid, encode_ts, encode_uuid, map_sqlx_err};
use crate::query::AuditLogsCol;
use crate::traits::GovernanceRepo;

fn row_to_workspace(row: &SqliteRow) -> Result<Workspace> {
    Ok(Workspace {
        name: row.get("name"),
        description: row.get("description"),
        created_at: decode_ts(row.get("created_at"), "workspaces.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "workspaces.updated_at")?,
    })
}

fn row_to_api_key(row: &SqliteRow) -> Result<ApiKeyRecord> {
    let role_raw: String = row.get("role");
    let exp_raw: Option<i64> = row.get("expires_at");
    Ok(ApiKeyRecord {
        id: ApiKeyId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "api_keys.id")?),
        name: row.get("name"),
        key_prefix: row.get("key_prefix"),
        key_hash: row.get("key_hash"),
        role: Role::from_str(&role_raw)?,
        workspace: row.get("workspace"),
        revoked: row.get::<i64, _>("revoked") != 0,
        created_at: decode_ts(row.get("created_at"), "api_keys.created_at")?,
        expires_at: exp_raw
            .map(|v| decode_ts(v, "api_keys.expires_at"))
            .transpose()?,
    })
}

fn row_to_audit(row: &SqliteRow) -> Result<AuditLogEntry> {
    Ok(AuditLogEntry {
        id: AuditLogId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "audit_logs.id")?),
        actor: row.get("actor"),
        role: row.get("role"),
        workspace: row.get("workspace"),
        method: row.get("method"),
        path: row.get("path"),
        status_code: row.get::<i64, _>("status_code") as i32,
        resource_kind: row.get("resource_kind"),
        resource_id: row.get("resource_id"),
        detail: row.get("detail"),
        occurred_at: decode_ts(row.get("occurred_at"), "audit_logs.occurred_at")?,
    })
}

#[async_trait]
impl GovernanceRepo for SqliteStorage {
    async fn upsert_workspace(&self, cmd: UpsertWorkspace) -> Result<Workspace> {
        let name = cmd.name.trim();
        if name.is_empty() {
            return Err(RustflowError::InvalidInput(
                "workspace name must not be empty".to_string(),
            ));
        }
        let now = encode_ts(now_utc());
        let row = sqlx::query(
            r#"
            INSERT INTO workspaces (name, description, created_at, updated_at)
            VALUES (?1, ?2, ?3, ?3)
            ON CONFLICT (name) DO UPDATE SET
                description = excluded.description,
                updated_at = excluded.updated_at
            RETURNING name, description, created_at, updated_at
            "#,
        )
        .bind(name)
        .bind(&cmd.description)
        .bind(now)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;
        row_to_workspace(&row)
    }

    async fn list_workspaces(&self) -> Result<Vec<Workspace>> {
        let rows = sqlx::query(
            "SELECT name, description, created_at, updated_at FROM workspaces ORDER BY name ASC",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;
        rows.iter().map(row_to_workspace).collect()
    }

    async fn delete_workspace(&self, name: &str) -> Result<bool> {
        if name == "default" {
            return Err(RustflowError::InvalidInput(
                "cannot delete the default workspace".to_string(),
            ));
        }
        let res = sqlx::query("DELETE FROM workspaces WHERE name = ?1")
            .bind(name)
            .execute(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn create_api_key(&self, cmd: CreateApiKeyRecord) -> Result<ApiKeyRecord> {
        let now = encode_ts(now_utc());
        let id = encode_uuid(ApiKeyId::new().into_uuid());
        let row = sqlx::query(
            r#"
            INSERT INTO api_keys (id, name, key_prefix, key_hash, role, workspace, revoked, created_at, expires_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7, ?8)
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
        .bind(cmd.expires_at.map(encode_ts))
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;
        row_to_api_key(&row)
    }

    async fn list_api_keys(&self) -> Result<Vec<ApiKeyRecord>> {
        let rows = sqlx::query(
            "SELECT id, name, key_prefix, key_hash, role, workspace, revoked, created_at, expires_at FROM api_keys ORDER BY created_at DESC",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;
        rows.iter().map(row_to_api_key).collect()
    }

    async fn find_api_key_by_hash(&self, key_hash: &str) -> Result<Option<ApiKeyRecord>> {
        let row = sqlx::query(
            "SELECT id, name, key_prefix, key_hash, role, workspace, revoked, created_at, expires_at FROM api_keys WHERE key_hash = ?1",
        )
        .bind(key_hash)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;
        row.as_ref().map(row_to_api_key).transpose()
    }

    async fn has_active_api_keys(&self) -> Result<bool> {
        let now = encode_ts(now_utc());
        let row = sqlx::query(
            "SELECT COUNT(1) AS cnt FROM api_keys WHERE revoked = 0 AND (expires_at IS NULL OR expires_at > ?1)",
        )
        .bind(now)
        .fetch_one(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;
        Ok(row.get::<i64, _>("cnt") > 0)
    }

    async fn has_any_api_keys(&self) -> Result<bool> {
        let row = sqlx::query("SELECT COUNT(1) AS cnt FROM api_keys")
            .fetch_one(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(row.get::<i64, _>("cnt") > 0)
    }

    async fn revoke_api_key(&self, id: ApiKeyId) -> Result<bool> {
        let res = sqlx::query("UPDATE api_keys SET revoked = 1 WHERE id = ?1")
            .bind(encode_uuid(id.into_uuid()))
            .execute(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn revoke_api_key_guarded(&self, id: ApiKeyId, allow_zero_admins: bool) -> Result<bool> {
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let id_str = encode_uuid(id.into_uuid());
        if !allow_zero_admins {
            let now = encode_ts(now_utc());
            let target = sqlx::query(
                "SELECT role, workspace, revoked, expires_at FROM api_keys WHERE id = ?1",
            )
            .bind(&id_str)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
            let Some(row) = target else {
                tx.commit().await.map_err(map_sqlx_err)?;
                return Ok(false);
            };
            let role: String = row.get("role");
            let workspace: String = row.get("workspace");
            let revoked: i64 = row.get("revoked");
            let expires_at: Option<i64> = row.get("expires_at");
            let is_active_admin =
                role == "admin" && revoked == 0 && expires_at.is_none_or(|exp| exp > now);
            if is_active_admin {
                let remaining_admins: i64 = sqlx::query_scalar(
                    "SELECT COUNT(1) FROM api_keys WHERE id != ?1 AND role = 'admin' AND revoked = 0 AND (expires_at IS NULL OR expires_at > ?2)",
                )
                .bind(&id_str)
                .bind(now)
                .fetch_one(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
                if remaining_admins == 0 {
                    return Err(RustflowError::Conflict(
                        "cannot revoke the last active admin API key without static admin credentials configured".to_string(),
                    ));
                }
                if workspace == "*" {
                    let remaining_global: i64 = sqlx::query_scalar(
                        "SELECT COUNT(1) FROM api_keys WHERE id != ?1 AND role = 'admin' AND workspace = '*' AND revoked = 0 AND (expires_at IS NULL OR expires_at > ?2)",
                    )
                    .bind(&id_str)
                    .bind(now)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(map_sqlx_err)?;
                    if remaining_global == 0 {
                        return Err(RustflowError::Conflict(
                            "cannot revoke the last active global (`*`) admin API key without static admin credentials configured".to_string(),
                        ));
                    }
                }
            }
        }
        let res = sqlx::query("UPDATE api_keys SET revoked = 1 WHERE id = ?1")
            .bind(&id_str)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn insert_audit_log(&self, entry: &AuditLogEntry) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO audit_logs (id, actor, role, workspace, method, path, status_code, resource_kind, resource_id, detail, occurred_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
            "#,
        )
        .bind(encode_uuid(entry.id.into_uuid()))
        .bind(&entry.actor)
        .bind(&entry.role)
        .bind(&entry.workspace)
        .bind(&entry.method)
        .bind(&entry.path)
        .bind(i64::from(entry.status_code))
        .bind(&entry.resource_kind)
        .bind(&entry.resource_id)
        .bind(&entry.detail)
        .bind(encode_ts(entry.occurred_at))
        .execute(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;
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
            stmt.and_where(Expr::col(AuditLogsCol::OccurredAt).gte(encode_ts(since)));
        }
        if let Some(until) = filter.until {
            stmt.and_where(Expr::col(AuditLogsCol::OccurredAt).lte(encode_ts(until)));
        }

        stmt.order_by(AuditLogsCol::OccurredAt, Order::Desc)
            .order_by(AuditLogsCol::Id, Order::Desc)
            .limit(u64::from(pagination.limit))
            .offset(u64::from(pagination.offset));

        let (sql, values) = stmt.build_sqlx(SqliteQueryBuilder);
        let rows = sqlx::query_with(AssertSqlSafe(sql), values)
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;
        rows.iter().map(row_to_audit).collect()
    }
}
