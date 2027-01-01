use async_trait::async_trait;
use rustflow_core::{Event, EventFilter, EventId, Pagination, Result};
use sea_query::{Expr, ExprTrait, Order, Query, SqliteQueryBuilder};
use sea_query_sqlx::SqlxBinder;
use sqlx::sqlite::SqliteRow;
use sqlx::{AssertSqlSafe, Row};

use super::SqliteStorage;
use super::codec::{
    decode_json, decode_ts, decode_uuid, encode_json, encode_ts, encode_uuid, map_sqlx_err,
};
use crate::query::EventsCol;
use crate::traits::EventRepo;

fn row_to_event(row: &SqliteRow) -> Result<Event> {
    Ok(Event {
        id: EventId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "events.id")?),
        name: row.get("name"),
        resource_id: row.get("resource_id"),
        resource_kind: row.get("resource_kind"),
        payload: decode_json(&row.get::<String, _>("payload_json"), "events.payload_json")?,
        occurred_at: decode_ts(row.get("occurred_at"), "events.occurred_at")?,
        received_at: decode_ts(row.get("received_at"), "events.received_at")?,
    })
}

pub(super) async fn insert_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    event: &Event,
) -> Result<()> {
    let payload_json = encode_json(&event.payload)?;
    sqlx::query(
                r#"
                INSERT INTO events (id, name, resource_id, resource_kind, payload_json, occurred_at, received_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                "#,
            )
            .bind(encode_uuid(event.id.into_uuid()))
            .bind(&event.name)
            .bind(&event.resource_id)
            .bind(&event.resource_kind)
            .bind(payload_json)
            .bind(encode_ts(event.occurred_at))
            .bind(encode_ts(event.received_at))
            .execute(&mut **tx)
            .await
            .map_err(map_sqlx_err)?;

    let now = chrono::Utc::now().timestamp_millis();
    sqlx::query(
        "INSERT INTO delivery_jobs(kind,job_id,created_ms,ready_ms)
        VALUES ('publish',$1,$2,$2),('evaluate',$1,$2,$2)",
    )
    .bind(event.id.to_string())
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(map_sqlx_err)?;
    Ok(())
}

#[async_trait]
impl EventRepo for SqliteStorage {
    async fn accept_webhook(&self, event: &Event, key: &str) -> Result<(Event, bool)> {
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let inserted = sqlx::query(
            "INSERT INTO webhook_keys(slug,request_key,event_id) VALUES ($1,$2,$3)
            ON CONFLICT (slug,request_key) DO NOTHING",
        )
        .bind(&event.resource_id)
        .bind(key)
        .bind(event.id.to_string())
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?
        .rows_affected()
            == 1;
        if inserted {
            insert_event(&mut tx, event).await?;
        }
        let row = sqlx::query(
            "SELECT e.* FROM events e JOIN webhook_keys k ON k.event_id=e.id
            WHERE k.slug=$1 AND k.request_key=$2",
        )
        .bind(&event.resource_id)
        .bind(key)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;
        let saved = row_to_event(&row)?;
        if !inserted && saved.payload != event.payload {
            return Err(rustflow_core::RustflowError::Conflict(
                "Idempotency-Key was already used for a different payload".into(),
            ));
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok((saved, inserted))
    }

    async fn get_event(&self, id: EventId) -> Result<Event> {
        let row = sqlx::query("SELECT * FROM events WHERE id=$1")
            .bind(id.to_string())
            .fetch_one(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;
        row_to_event(&row)
    }

    async fn get_events(&self, ids: &[EventId]) -> Result<Vec<Event>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows =
            sqlx::query("SELECT * FROM events WHERE id IN (SELECT value FROM json_each($1))")
                .bind(encode_json(&serde_json::json!(
                    ids.iter().map(ToString::to_string).collect::<Vec<_>>()
                ))?)
                .fetch_all(self.read_pool())
                .await
                .map_err(map_sqlx_err)?;
        rows.iter().map(row_to_event).collect()
    }

    async fn insert_events_batch(&self, events: &[Event]) -> Result<u64> {
        if events.is_empty() {
            return Ok(0);
        }

        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let mut inserted = 0u64;

        for event in events {
            insert_event(&mut tx, event).await?;
            inserted += 1;
        }

        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(inserted)
    }

    async fn list_events(
        &self,
        filter: &EventFilter,
        pagination: Pagination,
    ) -> Result<Vec<Event>> {
        let mut stmt = Query::select();
        stmt.columns([
            EventsCol::Id,
            EventsCol::Name,
            EventsCol::ResourceId,
            EventsCol::ResourceKind,
            EventsCol::PayloadJson,
            EventsCol::OccurredAt,
            EventsCol::ReceivedAt,
        ])
        .from(EventsCol::Table);

        if let Some(ref prefix) = filter.name_prefix
            && !prefix.is_empty()
        {
            stmt.and_where(Expr::cust_with_values(
                "SUBSTR(name, 1, length(?)) = ?",
                [prefix.as_str(), prefix.as_str()],
            ));
        }
        if let Some(ref kind) = filter.resource_kind {
            stmt.and_where(Expr::col(EventsCol::ResourceKind).eq(kind.as_str()));
        }
        if let Some(ref resource_id) = filter.resource_id {
            stmt.and_where(Expr::col(EventsCol::ResourceId).eq(resource_id.as_str()));
        }
        if let Some(after) = filter.occurred_after {
            stmt.and_where(Expr::col(EventsCol::OccurredAt).gte(encode_ts(after)));
        }
        if let Some(before) = filter.occurred_before {
            stmt.and_where(Expr::col(EventsCol::OccurredAt).lte(encode_ts(before)));
        }

        stmt.order_by(EventsCol::OccurredAt, Order::Desc)
            .order_by(EventsCol::Id, Order::Desc)
            .limit(u64::from(pagination.limit))
            .offset(u64::from(pagination.offset));

        let (sql, values) = stmt.build_sqlx(SqliteQueryBuilder);
        let rows = sqlx::query_with(AssertSqlSafe(sql), values)
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_event).collect()
    }
}
