use async_trait::async_trait;
use rustflow_core::{
    BlockDocument, BlockId, BlockType, Pagination, Result, RustflowError, UpsertBlockDocument,
    UpsertBlockType, now_utc,
};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{
    decode_json, decode_ts, decode_uuid, encode_json, encode_ts, encode_uuid, map_sqlx_err,
};
use crate::traits::BlockRepo;

fn row_to_block_type(row: &SqliteRow) -> Result<BlockType> {
    let secret_raw: String = row.get("secret_fields_json");
    let secret_fields: Vec<String> = serde_json::from_str(&secret_raw).map_err(|err| {
        RustflowError::Serialization(format!("invalid block_types.secret_fields_json: {err}"))
    })?;
    Ok(BlockType {
        slug: row.get("slug"),
        display_name: row.get("display_name"),
        description: row.get("description"),
        schema: decode_json(
            &row.get::<String, _>("schema_json"),
            "block_types.schema_json",
        )?,
        secret_fields,
        builtin: false,
        created_at: decode_ts(row.get("created_at"), "block_types.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "block_types.updated_at")?,
    })
}

fn row_to_block_doc(row: &SqliteRow) -> Result<BlockDocument> {
    Ok(BlockDocument {
        id: BlockId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "blocks.id")?),
        block_type_slug: row.get("block_type_slug"),
        name: row.get("name"),
        data: decode_json(&row.get::<String, _>("data_json"), "blocks.data_json")?,
        description: row.get("description"),
        created_at: decode_ts(row.get("created_at"), "blocks.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "blocks.updated_at")?,
    })
}

#[async_trait]
impl BlockRepo for SqliteStorage {
    async fn upsert_block_type(&self, cmd: UpsertBlockType) -> Result<BlockType> {
        let now = encode_ts(now_utc());
        let schema_json = encode_json(&cmd.schema)?;
        let secret_fields_json = serde_json::to_string(&cmd.secret_fields)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;

        let row = sqlx::query(
            r#"
            INSERT INTO block_types (slug, display_name, description, schema_json, secret_fields_json, created_at, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
            ON CONFLICT (slug) DO UPDATE SET
                display_name = excluded.display_name,
                description = excluded.description,
                schema_json = excluded.schema_json,
                secret_fields_json = excluded.secret_fields_json,
                updated_at = excluded.updated_at
            RETURNING slug, display_name, description, schema_json, secret_fields_json, created_at, updated_at
            "#,
        )
        .bind(cmd.slug.trim())
        .bind(cmd.display_name.trim())
        .bind(&cmd.description)
        .bind(schema_json)
        .bind(secret_fields_json)
        .bind(now)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        row_to_block_type(&row)
    }

    async fn list_custom_block_types(&self) -> Result<Vec<BlockType>> {
        let rows = sqlx::query(
            "SELECT slug, display_name, description, schema_json, secret_fields_json, created_at, updated_at FROM block_types ORDER BY slug ASC",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;
        rows.iter().map(row_to_block_type).collect()
    }

    async fn upsert_block_document(&self, cmd: UpsertBlockDocument) -> Result<BlockDocument> {
        let now = encode_ts(now_utc());
        let id = encode_uuid(BlockId::new().into_uuid());
        let data_json = encode_json(&cmd.data)?;

        let row = sqlx::query(
            r#"
            INSERT INTO blocks (id, block_type_slug, name, data_json, description, created_at, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
            ON CONFLICT (block_type_slug, name) DO UPDATE SET
                data_json = excluded.data_json,
                description = excluded.description,
                updated_at = excluded.updated_at
            RETURNING id, block_type_slug, name, data_json, description, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(cmd.block_type_slug.trim())
        .bind(cmd.name.trim())
        .bind(data_json)
        .bind(&cmd.description)
        .bind(now)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        row_to_block_doc(&row)
    }

    async fn get_block_document(
        &self,
        block_type_slug: &str,
        name: &str,
    ) -> Result<Option<BlockDocument>> {
        let row = sqlx::query(
            "SELECT id, block_type_slug, name, data_json, description, created_at, updated_at FROM blocks WHERE block_type_slug = ?1 AND name = ?2",
        )
        .bind(block_type_slug)
        .bind(name)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_block_doc).transpose()
    }

    async fn list_block_documents(
        &self,
        block_type_slug: Option<&str>,
        pagination: Pagination,
    ) -> Result<Vec<BlockDocument>> {
        let rows = if let Some(slug) = block_type_slug {
            sqlx::query(
                "SELECT id, block_type_slug, name, data_json, description, created_at, updated_at FROM blocks WHERE block_type_slug = ?1 ORDER BY name ASC LIMIT ?2 OFFSET ?3",
            )
            .bind(slug)
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?
        } else {
            sqlx::query(
                "SELECT id, block_type_slug, name, data_json, description, created_at, updated_at FROM blocks ORDER BY block_type_slug ASC, name ASC LIMIT ?1 OFFSET ?2",
            )
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?
        };
        rows.iter().map(row_to_block_doc).collect()
    }

    async fn delete_block_document(&self, block_type_slug: &str, name: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM blocks WHERE block_type_slug = ?1 AND name = ?2")
            .bind(block_type_slug)
            .bind(name)
            .execute(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }
}
