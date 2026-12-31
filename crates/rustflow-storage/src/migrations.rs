//! Cross-platform SQLx migrations. New databases use LF. Early Windows
//! checkouts embedded CRLF, which SQLx includes in the migration checksum.

use sqlx::migrate::{AppliedMigration, Migrate, MigrateError, Migration, Migrator};
use sqlx::{AssertSqlSafe, Database, Pool, SqlSafeStr};

const LAST_LEGACY_MIGRATION: i64 = 20260101000011;

fn with_sql(migration: &Migration, sql: String) -> Migration {
    // The only source is the embedded SQL. No database text is ever executed.
    Migration::new(
        migration.version,
        migration.description.clone(),
        migration.migration_type,
        AssertSqlSafe(sql).into_sql_str(),
        migration.no_tx,
    )
}

fn compatible_migrations(source: &Migrator, applied: &[AppliedMigration]) -> Migrator {
    let migrations = source
        .iter()
        .map(|migration| {
            // Also handle existing working trees that predate the LF checkout rule.
            let canonical = if migration.sql.as_str().contains("\r\n") {
                with_sql(migration, migration.sql.as_str().replace("\r\n", "\n"))
            } else {
                migration.clone()
            };
            if canonical.version <= LAST_LEGACY_MIGRATION
                && let Some(old) = applied.iter().find(|m| m.version == canonical.version)
                && old.checksum != canonical.checksum
            {
                let windows = with_sql(&canonical, canonical.sql.as_str().replace('\n', "\r\n"));
                if windows.checksum == old.checksum {
                    return windows;
                }
            }
            // Let SQLx reject unknown checksums, missing versions and dirty migrations.
            canonical
        })
        .collect();
    Migrator::with_migrations(migrations)
}

pub(crate) async fn run<DB: Database>(
    pool: &Pool<DB>,
    source: &Migrator,
) -> Result<(), MigrateError>
where
    DB::Connection: Migrate,
{
    let mut conn = pool.acquire().await?;
    // Hold the same SQLx lock across history inspection and application, including
    // on PostgreSQL where the advisory lock belongs to this physical connection.
    conn.lock().await?;
    let result = async {
        conn.ensure_migrations_table("_sqlx_migrations").await?;
        let applied = conn.list_applied_migrations("_sqlx_migrations").await?;
        let mut migrator = compatible_migrations(source, &applied);
        migrator.set_locking(false);
        migrator.run_direct(None, &mut *conn, false).await
    }
    .await;
    let unlocked = conn.unlock().await;
    if unlocked.is_err() {
        conn.close_on_drop();
    }
    result.and(unlocked)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::SqlitePool;

    static SQLITE: Migrator = sqlx::migrate!("./migrations/sqlite");

    #[tokio::test]
    async fn upgrades_crlf_history_without_editing_it_or_replaying_sql() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        let first_eight = SQLITE
            .iter()
            .take(8)
            .map(|m| {
                with_sql(
                    m,
                    m.sql.as_str().replace("\r\n", "\n").replace('\n', "\r\n"),
                )
            })
            .collect();
        let legacy = Migrator::with_migrations(first_eight);
        legacy.run(&pool).await.unwrap();
        sqlx::query("INSERT INTO flows (id, namespace, name, created_at, updated_at) VALUES ('existing', 'test', 'preserved', 1, 1)")
            .execute(&pool).await.unwrap();

        run(&pool, &SQLITE).await.unwrap();
        run(&pool, &SQLITE).await.unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let history = conn
            .list_applied_migrations("_sqlx_migrations")
            .await
            .unwrap();
        assert_eq!(history.len(), SQLITE.iter().len());
        for (old, stored) in legacy.iter().zip(&history) {
            assert_eq!(old.checksum, stored.checksum);
        }
        for (new, stored) in SQLITE.iter().zip(&history).skip(8) {
            assert_eq!(
                with_sql(new, new.sql.as_str().replace("\r\n", "\n")).checksum,
                stored.checksum
            );
        }
        let name: String = sqlx::query_scalar("SELECT name FROM flows WHERE id = 'existing'")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(name, "preserved");
    }

    #[tokio::test]
    async fn rejects_real_changes_to_applied_scripts() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        let first = SQLITE.iter().next().unwrap();
        let changed = with_sql(
            first,
            format!("{}\n-- different revision\n", first.sql.as_str()),
        );
        Migrator::with_migrations(vec![changed])
            .run(&pool)
            .await
            .unwrap();
        assert!(
            matches!(run(&pool, &SQLITE).await, Err(MigrateError::VersionMismatch(v)) if v == first.version)
        );
    }
}
