//! #457: the dashboard's usage log (V33 table `ui_usage`). Written by
//! `POST /api/v1/ui-usage`, read by its summary, pruned after
//! [`crate::ui_usage::RETENTION_DAYS`]. Every query reads by `ts_ms`, the
//! table's one index.

use sqlx::sqlite::SqlitePool;

use crate::error::Result;
use crate::ui_usage::{UsageEvent, UsageRow};

/// Store `events` in one transaction (all or nothing). Each row's `live`
/// is whether a streaming event was delivering when the batch arrived
/// (`streaming_events.delivering_activated`), read inside the same
/// transaction. Returns that flag.
pub async fn insert_ui_usage_batch(pool: &SqlitePool, events: &[UsageEvent]) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let live: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM streaming_events WHERE delivering_activated = 1)",
    )
    .fetch_one(&mut *tx)
    .await?;
    for event in events {
        sqlx::query(
            "INSERT INTO ui_usage (ts_ms, page, control, kind, live) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(event.ts_ms)
        .bind(&event.page)
        .bind(&event.control)
        .bind(event.kind.as_str())
        .bind(live)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(live)
}

/// One summary row as SQLite answers it.
type RowTuple = (String, String, String, i64, i64, i64, i64, i64);

/// The window `from_ms..=to_ms`, one GROUP BY: per (page, control, kind)
/// the count, the distinct days with a use by the box's local calendar
/// (SQLite `localtime`), the first and the last use, and the uses while an
/// event was delivering. Most used first.
pub async fn ui_usage_summary_rows(
    pool: &SqlitePool,
    from_ms: i64,
    to_ms: i64,
) -> Result<Vec<UsageRow>> {
    let rows: Vec<RowTuple> = sqlx::query_as(
        "SELECT page, control, kind, COUNT(*), \
                COUNT(DISTINCT date(ts_ms / 1000, 'unixepoch', 'localtime')), \
                MIN(ts_ms), MAX(ts_ms), SUM(live) \
         FROM ui_usage WHERE ts_ms >= ? AND ts_ms <= ? \
         GROUP BY page, control, kind \
         ORDER BY COUNT(*) DESC, page, control, kind",
    )
    .bind(from_ms)
    .bind(to_ms)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(page, control, kind, count, days_used, first_ms, last_ms, live)| UsageRow {
                page,
                control,
                kind,
                count,
                days_used,
                first_ms,
                last_ms,
                live,
            },
        )
        .collect())
}

/// Delete at most `limit` rows older than `cutoff_ms` (oldest first);
/// returns the number deleted.
pub async fn prune_ui_usage(pool: &SqlitePool, cutoff_ms: i64, limit: i64) -> Result<u64> {
    let done = sqlx::query(
        "DELETE FROM ui_usage WHERE rowid IN \
         (SELECT rowid FROM ui_usage WHERE ts_ms < ? ORDER BY ts_ms LIMIT ?)",
    )
    .bind(cutoff_ms)
    .bind(limit)
    .execute(pool)
    .await?;
    Ok(done.rows_affected())
}

#[cfg(test)]
#[path = "ui_usage_tests.rs"]
mod tests;
