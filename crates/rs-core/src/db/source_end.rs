//! #446: the deliberate source end of a delivery instance
//! (`delivery_instances.source_ended_at` / `source_ended_chunk_id`, V32).
//!
//! The auto-stop window is computed from this column, never from the audit
//! log: audit rows are a lossy trail (a full channel, a batch dropped on
//! SQLITE_BUSY). The host's source-end watch is the only writer; it compares
//! its desired state with the column every tick and rewrites until they are
//! equal, so a failed write heals on the next tick.

use chrono::{DateTime, Utc};
use sqlx::Row;
use sqlx::sqlite::SqlitePool;

use crate::error::Result;

/// When the VPS accepted a deliberate end of the source, and its last chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceEndMark {
    pub at: DateTime<Utc>,
    pub chunk_id: i64,
}

/// Write the source end of instance `id` (`None` clears it). Returns whether
/// a row was updated (`false`: the instance row is gone).
pub async fn set_delivery_instance_source_end(
    pool: &SqlitePool,
    id: i64,
    mark: Option<SourceEndMark>,
) -> Result<bool> {
    let done = sqlx::query(
        "UPDATE delivery_instances SET source_ended_at = ?1, source_ended_chunk_id = ?2 \
         WHERE id = ?3",
    )
    .bind(mark.map(|m| m.at.to_rfc3339()))
    .bind(mark.map(|m| m.chunk_id))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(done.rows_affected() == 1)
}

/// The source end of instance `id`: `Ok(None)` when there is none, the row
/// is gone, or the stored time does not parse (logged: never stop on a guess).
pub async fn get_delivery_instance_source_end(
    pool: &SqlitePool,
    id: i64,
) -> Result<Option<SourceEndMark>> {
    let row = sqlx::query(
        "SELECT source_ended_at, source_ended_chunk_id FROM delivery_instances WHERE id = ?1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let at: Option<String> = row.get("source_ended_at");
    let chunk_id: Option<i64> = row.get("source_ended_chunk_id");
    let (Some(at), Some(chunk_id)) = (at, chunk_id) else {
        return Ok(None);
    };
    match DateTime::parse_from_rfc3339(&at) {
        Ok(at) => Ok(Some(SourceEndMark {
            at: at.with_timezone(&Utc),
            chunk_id,
        })),
        Err(e) => {
            tracing::error!(
                instance_id = id,
                source_ended_at = %at,
                "source end: unreadable source_ended_at, treated as none: {e}"
            );
            Ok(None)
        }
    }
}

#[cfg(test)]
#[path = "source_end_tests.rs"]
mod tests;
