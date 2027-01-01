use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{Event, EventFilter, EventId, Pagination, Result, truncate_micros};
use sea_query::{Expr, ExprTrait, LikeExpr, Order, PostgresQueryBuilder, Query};
use sea_query_sqlx::SqlxBinder;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::query::{EventsCol, escape_like_prefix};
use crate::traits::EventRepo;

fn row_to_event(row: &PgRow) -> Result<Event> {
    Ok(Event {
        id: EventId::from_uuid(row.get::<Uuid, _>("id")),
        name: row.get("name"),
        resource_id: row.get("resource_id"),
        resource_kind: row.get("resource_kind"),
        payload: row.get::<serde_json::Value, _>("payload"),
        occurred_at: row.get::<DateTime<Utc>, _>("occurred_at"),
        received_at: row.get::<DateTime<Utc>, _>("received_at"),
    })
}

pub(super) async fn insert_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    event: &Event,
) -> Result<()> {
    // The event and both delivery lanes have a single statement boundary
    // even when called from a state transition or webhook transaction.
    sqlx::query(
        "WITH saved AS (
            INSERT INTO events (id,name,resource_id,resource_kind,payload,occurred_at,received_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING id
         )
         INSERT INTO delivery_jobs(kind,job_id,created_ms,ready_ms)
         SELECT lane.kind,saved.id::text,$8,$8 FROM saved
         CROSS JOIN (VALUES ('publish'),('evaluate')) AS lane(kind)",
    )
    .bind(event.id.into_uuid())
    .bind(&event.name)
    .bind(&event.resource_id)
    .bind(&event.resource_kind)
    .bind(&event.payload)
    .bind(truncate_micros(event.occurred_at))
    .bind(truncate_micros(event.received_at))
    .bind(Utc::now().timestamp_millis())
    .execute(&mut **tx)
    .await
    .map_err(map_pg_err)?;
    Ok(())
}

#[async_trait]
impl EventRepo for PostgresStorage {
    async fn accept_webhook(&self, event: &Event, key: &str) -> Result<(Event, bool)> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let inserted = sqlx::query(
            "INSERT INTO webhook_keys(slug,request_key,event_id) VALUES ($1,$2,$3)
            ON CONFLICT (slug,request_key) DO NOTHING",
        )
        .bind(&event.resource_id)
        .bind(key)
        .bind(event.id.into_uuid())
        .execute(&mut *tx)
        .await
        .map_err(map_pg_err)?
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
        .map_err(map_pg_err)?;
        let saved = row_to_event(&row)?;
        if !inserted && saved.payload != event.payload {
            return Err(rustflow_core::RustflowError::Conflict(
                "Idempotency-Key was already used for a different payload".into(),
            ));
        }
        tx.commit().await.map_err(map_pg_err)?;
        Ok((saved, inserted))
    }

    async fn get_event(&self, id: EventId) -> Result<Event> {
        let row = sqlx::query("SELECT * FROM events WHERE id=$1")
            .bind(id.into_uuid())
            .fetch_one(self.pool())
            .await
            .map_err(map_pg_err)?;
        row_to_event(&row)
    }

    async fn get_events(&self, ids: &[EventId]) -> Result<Vec<Event>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows = sqlx::query("SELECT * FROM events WHERE id=ANY($1)")
            .bind(ids.iter().map(|id| id.into_uuid()).collect::<Vec<_>>())
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;
        rows.iter().map(row_to_event).collect()
    }

    async fn insert_events_batch(&self, events: &[Event]) -> Result<u64> {
        if events.is_empty() {
            return Ok(0);
        }

        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        // Chunk only the wire buffers. A conflict in the final chunk
        // still rolls back every previous event and delivery job.
        for chunk in events.chunks(512) {
            if let [event] = chunk {
                insert_event(&mut tx, event).await?;
                continue;
            }
            let mut ids = Vec::with_capacity(chunk.len());
            let mut names = Vec::with_capacity(chunk.len());
            let mut resources = Vec::with_capacity(chunk.len());
            let mut kinds = Vec::with_capacity(chunk.len());
            let mut payloads = Vec::with_capacity(chunk.len());
            let mut occurred = Vec::with_capacity(chunk.len());
            let mut received = Vec::with_capacity(chunk.len());
            for event in chunk {
                ids.push(event.id.into_uuid());
                names.push(event.name.as_str());
                resources.push(event.resource_id.as_str());
                kinds.push(event.resource_kind.as_str());
                payloads.push(sqlx::types::Json(&event.payload));
                occurred.push(truncate_micros(event.occurred_at));
                received.push(truncate_micros(event.received_at));
            }
            sqlx::query(
                "WITH input AS (
                    SELECT * FROM UNNEST($1::uuid[],$2::text[],$3::text[],$4::text[],
                       $5::jsonb[],$6::timestamptz[],$7::timestamptz[]) WITH ORDINALITY
                       AS t(id,name,resource_id,resource_kind,payload,occurred_at,received_at,pos)
                 ), saved AS (
                    INSERT INTO events (id,name,resource_id,resource_kind,payload,occurred_at,received_at)
                    SELECT id,name,resource_id,resource_kind,payload,occurred_at,received_at FROM input
                    RETURNING id
                 )
                 INSERT INTO delivery_jobs(kind,job_id,created_ms,ready_ms)
                 SELECT lane.kind,saved.id::text,$8,$8 FROM saved JOIN input USING(id)
                 CROSS JOIN (VALUES (1,'publish'),(2,'evaluate')) AS lane(num,kind)
                 ORDER BY input.pos,lane.num"
            ).bind(ids).bind(names).bind(resources).bind(kinds).bind(payloads)
                .bind(occurred).bind(received).bind(Utc::now().timestamp_millis())
                .execute(&mut *tx).await.map_err(map_pg_err)?;
        }
        tx.commit().await.map_err(map_pg_err)?;
        Ok(events.len() as u64)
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
            EventsCol::Payload,
            EventsCol::OccurredAt,
            EventsCol::ReceivedAt,
        ])
        .from(EventsCol::Table);

        if let Some(ref prefix) = filter.name_prefix
            && !prefix.is_empty()
        {
            stmt.and_where(
                Expr::col(EventsCol::Name)
                    .like(LikeExpr::new(escape_like_prefix(prefix)).escape('\\')),
            );
        }
        if let Some(ref kind) = filter.resource_kind {
            stmt.and_where(Expr::col(EventsCol::ResourceKind).eq(kind.as_str()));
        }
        if let Some(ref resource_id) = filter.resource_id {
            stmt.and_where(Expr::col(EventsCol::ResourceId).eq(resource_id.as_str()));
        }
        if let Some(after) = filter.occurred_after {
            stmt.and_where(Expr::col(EventsCol::OccurredAt).gte(truncate_micros(after)));
        }
        if let Some(before) = filter.occurred_before {
            stmt.and_where(Expr::col(EventsCol::OccurredAt).lte(truncate_micros(before)));
        }

        stmt.order_by(EventsCol::OccurredAt, Order::Desc)
            .order_by(EventsCol::Id, Order::Desc)
            .limit(u64::from(pagination.limit))
            .offset(u64::from(pagination.offset));

        let (sql, values) = stmt.build_sqlx(PostgresQueryBuilder);
        let rows = sqlx::query_with(AssertSqlSafe(sql), values)
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;

        rows.iter().map(row_to_event).collect()
    }
}
