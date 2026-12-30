use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    BlockDocument, BlockId, BlockType, Pagination, Result, RustflowError, UpsertBlockDocument,
    UpsertBlockType, now_utc,
};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::traits::BlockRepo;

fn row_to_block_type(row: &PgRow) -> Result<BlockType> {
    let secret_val: serde_json::Value = row.get("secret_fields");
    let secret_fields: Vec<String> = serde_json::from_value(secret_val).map_err(|err| {
        RustflowError::Serialization(format!("invalid block_types.secret_fields JSONB: {err}"))
    })?;
    Ok(BlockType {
        slug: row.get("slug"),
        display_name: row.get("display_name"),
        description: row.get("description"),
        schema: row.get::<serde_json::Value, _>("schema"),
        secret_fields,
        builtin: false,
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    })
}

fn row_to_block_doc(row: &PgRow) -> BlockDocument {
    BlockDocument {
        id: BlockId::from_uuid(row.get::<Uuid, _>("id")),
        block_type_slug: row.get("block_type_slug"),
        name: row.get("name"),
        data: row.get::<serde_json::Value, _>("data"),
        description: row.get("description"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    }
}

#[async_trait]
impl BlockRepo for PostgresStorage {
    async fn upsert_block_type(&self, cmd: UpsertBlockType) -> Result<BlockType> {
        let now = now_utc();
        let secret_val = serde_json::to_value(&cmd.secret_fields)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;

        let row = sqlx::query(
            r#"
            INSERT INTO block_types (slug, display_name, description, schema, secret_fields, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $6)
            ON CONFLICT (slug) DO UPDATE SET
                display_name = EXCLUDED.display_name,
                description = EXCLUDED.description,
                schema = EXCLUDED.schema,
                secret_fields = EXCLUDED.secret_fields,
                updated_at = EXCLUDED.updated_at
            RETURNING slug, display_name, description, schema, secret_fields, created_at, updated_at
            "#,
        )
        .bind(cmd.slug.trim())
        .bind(cmd.display_name.trim())
        .bind(&cmd.description)
        .bind(&cmd.schema)
        .bind(secret_val)
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;

        row_to_block_type(&row)
    }

    async fn list_custom_block_types(&self) -> Result<Vec<BlockType>> {
        let rows = sqlx::query(
            "SELECT slug, display_name, description, schema, secret_fields, created_at, updated_at FROM block_types ORDER BY slug ASC",
        )
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;
        rows.iter().map(row_to_block_type).collect()
    }

    async fn upsert_block_document(&self, cmd: UpsertBlockDocument) -> Result<BlockDocument> {
        let now = now_utc();
        let id = BlockId::new().into_uuid();

        let row = sqlx::query(
            r#"
            INSERT INTO blocks (id, block_type_slug, name, data, description, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $6)
            ON CONFLICT (block_type_slug, name) DO UPDATE SET
                data = EXCLUDED.data,
                description = EXCLUDED.description,
                updated_at = EXCLUDED.updated_at
            RETURNING id, block_type_slug, name, data, description, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(cmd.block_type_slug.trim())
        .bind(cmd.name.trim())
        .bind(&cmd.data)
        .bind(&cmd.description)
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(row_to_block_doc(&row))
    }

    async fn get_block_document(
        &self,
        block_type_slug: &str,
        name: &str,
    ) -> Result<Option<BlockDocument>> {
        let row = sqlx::query(
            "SELECT id, block_type_slug, name, data, description, created_at, updated_at FROM blocks WHERE block_type_slug = $1 AND name = $2",
        )
        .bind(block_type_slug)
        .bind(name)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(row.as_ref().map(row_to_block_doc))
    }

    async fn list_block_documents(
        &self,
        block_type_slug: Option<&str>,
        pagination: Pagination,
    ) -> Result<Vec<BlockDocument>> {
        let rows = if let Some(slug) = block_type_slug {
            sqlx::query(
                "SELECT id, block_type_slug, name, data, description, created_at, updated_at FROM blocks WHERE block_type_slug = $1 ORDER BY name ASC LIMIT $2 OFFSET $3",
            )
            .bind(slug)
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?
        } else {
            sqlx::query(
                "SELECT id, block_type_slug, name, data, description, created_at, updated_at FROM blocks ORDER BY block_type_slug ASC, name ASC LIMIT $1 OFFSET $2",
            )
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?
        };
        Ok(rows.iter().map(row_to_block_doc).collect())
    }

    async fn delete_block_document(&self, block_type_slug: &str, name: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM blocks WHERE block_type_slug = $1 AND name = $2")
            .bind(block_type_slug)
            .bind(name)
            .execute(self.pool())
            .await
            .map_err(map_pg_err)?;
        Ok(res.rows_affected() > 0)
    }
}
