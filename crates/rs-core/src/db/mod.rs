use sqlx::Row;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use std::path::Path;
use std::str::FromStr;

use crate::error::Result;
use crate::models::{ChunkRecord, ChunkStats, ClientProfile, StreamingEvent};

mod templates;
pub use templates::*;

pub mod v2;
pub use v2::*;

pub mod source_end;
pub use source_end::{
    SourceEndMark, get_delivery_instance_source_end, set_delivery_instance_source_end,
};

pub mod av_gate;
pub mod oauth_device_grants;
pub mod youtube_oauth;

mod migrations;
pub use migrations::{MAX_SCHEMA_VERSION, current_schema_version, run_migrations};

pub mod upload;
pub use upload::{
    StorageTurn, StoredChunk, chunk_the_storage_had, count_permanently_failed_since,
    list_recent_uploads, mark_upload_permanently_failed, pick_next_uploadable_chunk,
    record_upload_attempt, record_upload_failure, record_upload_success, reset_orphaned_in_process,
};

pub mod audit;

pub mod drift;

pub mod metrics;

pub mod ui_usage;

pub mod rig_state;

pub mod text_check;
pub use ui_usage::{insert_ui_usage_batch, prune_ui_usage, ui_usage_summary_rows};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod rig_state_tests;

#[cfg(test)]
mod rescue_video_ref_tests;

#[cfg(test)]
mod upload_tests;

#[cfg(test)]
mod template_tests;

#[cfg(test)]
mod delivery_log_tests;

#[cfg(test)]
mod delivery_status_tests;

#[cfg(test)]
mod migration_tests;

#[cfg(test)]
mod audit_tests;

#[cfg(test)]
mod drift_tests;

#[cfg(test)]
mod lag_tests;

#[cfg(test)]
mod metrics_tests;

#[cfg(test)]
mod pool_tests;

#[cfg(test)]
mod streaming_event_flag_tests;

#[cfg(test)]
mod v2_tests;

#[cfg(test)]
mod migration_v31_tests;

#[cfg(test)]
mod chunk_stats_tests;

#[cfg(test)]
mod oauth_device_grants_tests;

#[cfg(test)]
mod youtube_oauth_tests;

/// Create a SQLite connection pool.
pub async fn create_pool(db_path: &Path) -> Result<SqlitePool> {
    let url = format!("sqlite:{}?mode=rwc", db_path.display());
    let options = SqliteConnectOptions::from_str(&url)?
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
        .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
        .busy_timeout(std::time::Duration::from_millis(5000))
        .create_if_missing(true)
        .pragma("foreign_keys", "1");

    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(options)
        .await?;

    Ok(pool)
}

/// Create an in-memory SQLite pool for testing.
pub async fn create_memory_pool() -> Result<SqlitePool> {
    let options = SqliteConnectOptions::from_str("sqlite::memory:")?
        .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
        .busy_timeout(std::time::Duration::from_millis(5000))
        .pragma("foreign_keys", "1");
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    Ok(pool)
}

// --- Client Profile ---

pub async fn get_client_profile(pool: &SqlitePool) -> Result<Option<ClientProfile>> {
    let row = sqlx::query("SELECT id, user_uuid FROM client_profile LIMIT 1")
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|r| ClientProfile {
        id: r.get("id"),
        user_uuid: r.get("user_uuid"),
    }))
}

pub async fn upsert_client_profile(pool: &SqlitePool, user_uuid: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO client_profile (id, user_uuid) VALUES (1, ?1)
         ON CONFLICT(id) DO UPDATE SET user_uuid = ?1",
    )
    .bind(user_uuid)
    .execute(pool)
    .await?;
    Ok(())
}

// --- Streaming Events ---

pub async fn get_streaming_event(pool: &SqlitePool) -> Result<Option<StreamingEvent>> {
    // Prefer the event with receiving_activated=1, fall back to highest ID
    let row = sqlx::query(
        "SELECT id, name, received_bytes, receiving_activated, delivering_activated, cache_delay_secs, created_from, rescue_video_url
         FROM streaming_events ORDER BY receiving_activated DESC, id DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;

    Ok(row.map(|r| StreamingEvent {
        id: r.get("id"),
        name: r.get("name"),
        received_bytes: r.get("received_bytes"),
        receiving_activated: r.get::<i32, _>("receiving_activated") != 0,
        delivering_activated: r.get::<i32, _>("delivering_activated") != 0,
        cache_delay_secs: r.get("cache_delay_secs"),
        created_from: r.get("created_from"),
        rescue_video_url: r.get("rescue_video_url"),
    }))
}

pub async fn get_streaming_event_by_id(
    pool: &SqlitePool,
    id: i64,
) -> Result<Option<StreamingEvent>> {
    let row = sqlx::query(
        "SELECT id, name, received_bytes, receiving_activated, delivering_activated, cache_delay_secs, created_from, rescue_video_url
         FROM streaming_events WHERE id = ?1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?;

    Ok(row.map(|r| StreamingEvent {
        id: r.get("id"),
        name: r.get("name"),
        received_bytes: r.get("received_bytes"),
        receiving_activated: r.get::<i32, _>("receiving_activated") != 0,
        delivering_activated: r.get::<i32, _>("delivering_activated") != 0,
        cache_delay_secs: r.get("cache_delay_secs"),
        created_from: r.get("created_from"),
        rescue_video_url: r.get("rescue_video_url"),
    }))
}

pub async fn upsert_streaming_event(pool: &SqlitePool, name: &str) -> Result<i64> {
    let row = sqlx::query(
        "INSERT INTO streaming_events (name, receiving_activated, delivering_activated)
         VALUES (?1, 1, 1)
         ON CONFLICT(name) DO UPDATE SET
             receiving_activated = 1,
             delivering_activated = 1
         RETURNING id",
    )
    .bind(name)
    .fetch_one(pool)
    .await?;
    Ok(row.get("id"))
}

pub async fn update_streaming_event_flags(
    pool: &SqlitePool,
    id: i64,
    receiving: bool,
    delivering: bool,
) -> Result<()> {
    let recv = receiving as i32;
    let deliv = delivering as i32;
    sqlx::query(
        "UPDATE streaming_events SET receiving_activated = ?1, delivering_activated = ?2 WHERE id = ?3",
    )
    .bind(recv)
    .bind(deliv)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn set_receiving_activated(pool: &SqlitePool, id: i64, receiving: bool) -> Result<()> {
    let val = receiving as i32;
    sqlx::query("UPDATE streaming_events SET receiving_activated = ?1 WHERE id = ?2")
        .bind(val)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn set_delivering_activated(pool: &SqlitePool, id: i64, delivering: bool) -> Result<()> {
    let val = delivering as i32;
    sqlx::query("UPDATE streaming_events SET delivering_activated = ?1 WHERE id = ?2")
        .bind(val)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Deactivate both receiving and delivering in a single atomic update.
pub async fn deactivate_event(pool: &SqlitePool, id: i64) -> Result<()> {
    sqlx::query(
        "UPDATE streaming_events SET receiving_activated = 0, delivering_activated = 0 WHERE id = ?1",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn update_received_bytes(
    pool: &SqlitePool,
    event_id: i64,
    additional_bytes: i64,
) -> Result<()> {
    sqlx::query("UPDATE streaming_events SET received_bytes = received_bytes + ?1 WHERE id = ?2")
        .bind(additional_bytes)
        .bind(event_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn delete_streaming_event(pool: &SqlitePool, id: i64) -> Result<()> {
    sqlx::query("DELETE FROM streaming_events WHERE id = ?1")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Returns true if `url` is still the `rescue_video_url` of any OTHER
/// template or event (excluding the ids passed in). An event created from
/// a template starts out sharing the exact same S3 URL as its template, so
/// before deleting a rescue-video S3 object we must confirm no sibling
/// template/event still points at it (#115).
pub async fn rescue_video_url_referenced_elsewhere(
    pool: &SqlitePool,
    url: &str,
    exclude_template_id: Option<i64>,
    exclude_event_id: Option<i64>,
) -> Result<bool> {
    let template_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM event_templates WHERE rescue_video_url = ?1 AND (?2 IS NULL OR id != ?2)",
    )
    .bind(url)
    .bind(exclude_template_id)
    .fetch_one(pool)
    .await?;

    let event_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM streaming_events WHERE rescue_video_url = ?1 AND (?2 IS NULL OR id != ?2)",
    )
    .bind(url)
    .bind(exclude_event_id)
    .fetch_one(pool)
    .await?;

    Ok(template_count + event_count > 0)
}

/// Delete all streaming events except the one with the given ID.
///
/// Returns the number of deleted rows. This prevents stale events from
/// interfering with `get_streaming_event()`.
pub async fn delete_other_streaming_events(pool: &SqlitePool, keep_id: i64) -> Result<u64> {
    let result = sqlx::query("DELETE FROM streaming_events WHERE id != ?1")
        .bind(keep_id)
        .execute(pool)
        .await?;
    Ok(result.rows_affected())
}

// --- Chunk Records ---

pub async fn insert_chunk(
    pool: &SqlitePool,
    streaming_event_id: i64,
    chunk_file_path: &str,
    data_size: i64,
    md5: &str,
    duration_ms: i64,
) -> Result<i64> {
    let row = sqlx::query(
        "INSERT INTO chunk_records (streaming_event_id, chunk_file_path, data_size, md5, sequence_number, duration_ms)
         VALUES (?1, ?2, ?3, ?4,
           COALESCE((SELECT MAX(sequence_number) FROM chunk_records WHERE streaming_event_id = ?1), 0) + 1,
           ?5
         ) RETURNING id",
    )
    .bind(streaming_event_id)
    .bind(chunk_file_path)
    .bind(data_size)
    .bind(md5)
    .bind(duration_ms)
    .fetch_one(pool)
    .await?;
    Ok(row.get("id"))
}

pub async fn get_unsent_chunks(pool: &SqlitePool, limit: i64) -> Result<Vec<ChunkRecord>> {
    let rows = sqlx::query(
        "SELECT id, streaming_event_id, chunk_file_path, data_size, created_at, md5,
         in_process, sent, sequence_number, duration_ms,
         upload_attempts, upload_first_attempt_at, upload_completed_at,
         upload_duration_ms, upload_last_error, upload_next_retry_at, upload_failed_permanently
         FROM chunk_records
         WHERE sent = 0 AND in_process = 0
         ORDER BY id ASC
         LIMIT ?1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;

    Ok(rows.into_iter().map(upload::row_to_chunk_record).collect())
}

pub async fn set_chunk_in_process(pool: &SqlitePool, id: i64, in_process: bool) -> Result<()> {
    let val = in_process as i32;
    sqlx::query("UPDATE chunk_records SET in_process = ?1 WHERE id = ?2")
        .bind(val)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn set_chunk_sent(pool: &SqlitePool, id: i64) -> Result<()> {
    sqlx::query(
        "UPDATE chunk_records SET sent = 1, in_process = 0, sent_at = datetime('now') WHERE id = ?1",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_chunks_paginated(
    pool: &SqlitePool,
    offset: i64,
    limit: i64,
) -> Result<Vec<ChunkRecord>> {
    let rows = sqlx::query(
        "SELECT id, streaming_event_id, chunk_file_path, data_size, created_at, md5,
         in_process, sent, sequence_number, duration_ms,
         upload_attempts, upload_first_attempt_at, upload_completed_at,
         upload_duration_ms, upload_last_error, upload_next_retry_at, upload_failed_permanently
         FROM chunk_records ORDER BY id DESC LIMIT ?1 OFFSET ?2",
    )
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;

    Ok(rows.into_iter().map(upload::row_to_chunk_record).collect())
}

pub async fn get_chunk_stats(pool: &SqlitePool, chunk_duration_ms: u64) -> Result<ChunkStats> {
    // `pending_chunks` matches the uploader's permanent-eligibility
    // criteria: sent=0 AND in_process=0 AND upload_failed_permanently=0.
    // (`pick_next_uploadable_chunk` ALSO honors `upload_next_retry_at`,
    // but a chunk in retry-backoff is genuinely "still pending -- will
    // be picked up soon", whereas a `failed_permanently` chunk will
    // never be picked up.) Without the failed-permanent filter, dead
    // chunks from prior runs showed up as "pending" forever and caused
    // the E2E gate (`pending_chunks > 0`) to fail on every run.
    let row = sqlx::query(
        r#"SELECT
            COUNT(*) as total_chunks,
            COALESCE(SUM(CASE WHEN sent = 0 AND in_process = 0 AND upload_failed_permanently = 0 THEN 1 ELSE 0 END), 0) as pending_chunks,
            COALESCE(SUM(CASE WHEN sent = 1 THEN 1 ELSE 0 END), 0) as sent_chunks,
            COALESCE(SUM(CASE WHEN in_process = 1 THEN 1 ELSE 0 END), 0) as in_process_chunks,
            COALESCE(SUM(data_size), 0) as total_bytes
           FROM chunk_records"#,
    )
    .fetch_one(pool)
    .await?;

    let total_chunks: i32 = row.get("total_chunks");
    let pending_chunks: i32 = row.get("pending_chunks");
    let sent_chunks: i32 = row.get("sent_chunks");
    let in_process_chunks: i32 = row.get("in_process_chunks");
    let total_bytes: i64 = row.get("total_bytes");

    Ok(ChunkStats {
        total_chunks: total_chunks as i64,
        pending_chunks: pending_chunks as i64,
        sent_chunks: sent_chunks as i64,
        in_process_chunks: in_process_chunks as i64,
        total_bytes,
        buffer_duration_secs: pending_chunks as f64 * (chunk_duration_ms as f64 / 1000.0),
    })
}

/// Get the first (minimum) chunk ID for a specific streaming event.
/// Returns None if no chunks exist for the event.
pub async fn get_first_chunk_id_for_event(
    pool: &SqlitePool,
    streaming_event_id: i64,
) -> Result<Option<i64>> {
    let row =
        sqlx::query("SELECT MIN(id) as min_id FROM chunk_records WHERE streaming_event_id = ?1")
            .bind(streaming_event_id)
            .fetch_one(pool)
            .await?;
    Ok(row.get::<Option<i64>, _>("min_id"))
}

/// Get the latest (maximum) chunk ID for a specific streaming event.
/// Returns None if no chunks exist for the event.
pub async fn get_latest_chunk_id_for_event(
    pool: &SqlitePool,
    streaming_event_id: i64,
) -> Result<Option<i64>> {
    let row =
        sqlx::query("SELECT MAX(id) as max_id FROM chunk_records WHERE streaming_event_id = ?1")
            .bind(streaming_event_id)
            .fetch_one(pool)
            .await?;
    Ok(row.get::<Option<i64>, _>("max_id"))
}

/// Get the first (minimum) sequence number for a specific streaming event.
/// Returns None if no chunks exist for the event.
pub async fn get_first_sequence_number_for_event(
    pool: &SqlitePool,
    streaming_event_id: i64,
) -> Result<Option<i64>> {
    let row = sqlx::query(
        "SELECT MIN(sequence_number) as min_seq FROM chunk_records WHERE streaming_event_id = ?1",
    )
    .bind(streaming_event_id)
    .fetch_one(pool)
    .await?;
    Ok(row.get::<Option<i64>, _>("min_seq"))
}

/// Get the latest (maximum) sequence number for a specific streaming event.
/// Returns None if no chunks exist for the event.
pub async fn get_latest_sequence_number_for_event(
    pool: &SqlitePool,
    streaming_event_id: i64,
) -> Result<Option<i64>> {
    let row = sqlx::query(
        "SELECT MAX(sequence_number) as max_seq FROM chunk_records WHERE streaming_event_id = ?1",
    )
    .bind(streaming_event_id)
    .fetch_one(pool)
    .await?;
    Ok(row.get::<Option<i64>, _>("max_seq"))
}

/// Strict live-edge per #174: returns `MAX(sequence_number) + 1` for the
/// event's sent chunks, or `1` if no chunks sent yet. Never returns a
/// historical chunk_id. The VPS warmup loop accumulates `delivery_delay_ms`
/// of NEW chunks before pushing.
pub async fn compute_target_start_chunk(pool: &SqlitePool, event_id: i64) -> Result<i64> {
    // STRICT live-edge: never replay historical chunks. Operator policy
    // (2026-05-07): when "Start Delivering" is pressed, the VPS must only
    // push chunks produced AFTER that moment. Returning latest+1 means
    // the VPS waits for the next chunk OBS will create. Combined with
    // S3 wipe in delivery::start_delivery, the VPS cannot replay any
    // pre-Start chunk regardless of S3 state.
    //
    // delivery_delay buffering is achieved by the warmup loop, which
    // accumulates `delivery_delay_ms` of NEW chunks before push begins.
    let row: Option<(Option<i64>,)> = sqlx::query_as(
        "SELECT MAX(sequence_number) FROM chunk_records
         WHERE streaming_event_id = ?1 AND sent = 1",
    )
    .bind(event_id)
    .fetch_optional(pool)
    .await?;

    let latest_seq = row.and_then(|(s,)| s).unwrap_or(0);
    Ok(latest_seq + 1)
}

/// Get all chunks for a specific streaming event, ordered by sequence number.
pub async fn get_chunks_for_event(
    pool: &SqlitePool,
    streaming_event_id: i64,
) -> Result<Vec<ChunkRecord>> {
    let rows = sqlx::query(
        "SELECT id, streaming_event_id, chunk_file_path, data_size, created_at, md5,
         in_process, sent, sequence_number, duration_ms,
         upload_attempts, upload_first_attempt_at, upload_completed_at,
         upload_duration_ms, upload_last_error, upload_next_retry_at, upload_failed_permanently
         FROM chunk_records WHERE streaming_event_id = ?1
         ORDER BY sequence_number ASC",
    )
    .bind(streaming_event_id)
    .fetch_all(pool)
    .await?;

    Ok(rows.into_iter().map(upload::row_to_chunk_record).collect())
}

/// Count chunks that have been sent to S3 for a specific streaming event.
pub async fn get_sent_chunk_count_for_event(
    pool: &SqlitePool,
    streaming_event_id: i64,
) -> Result<i64> {
    let row = sqlx::query(
        "SELECT COUNT(*) as cnt FROM chunk_records WHERE streaming_event_id = ?1 AND sent = 1",
    )
    .bind(streaming_event_id)
    .fetch_one(pool)
    .await?;
    Ok(row.get::<i32, _>("cnt") as i64)
}

/// Count chunks on local disk that the uploader will still pick up for a
/// specific streaming event. Mirrors `get_chunk_stats`'s pending criteria:
/// excludes `upload_failed_permanently=1` so dead chunks from prior runs
/// don't inflate the dashboard's `local_buffer_chunks` indicator forever.
pub async fn get_pending_chunk_count_for_event(
    pool: &SqlitePool,
    streaming_event_id: i64,
) -> Result<i64> {
    let row = sqlx::query(
        "SELECT COUNT(*) as cnt FROM chunk_records
         WHERE streaming_event_id = ?1
           AND sent = 0
           AND upload_failed_permanently = 0",
    )
    .bind(streaming_event_id)
    .fetch_one(pool)
    .await?;
    Ok(row.get::<i32, _>("cnt") as i64)
}

/// The highest `sequence_number` already sent to S3 for an event: the chunk
/// id the VPS reads last. `None` before the first upload. #408 announces it
/// as the end of the source after a deliberate OBS stop.
pub async fn get_last_sent_sequence_for_event(
    pool: &SqlitePool,
    streaming_event_id: i64,
) -> Result<Option<i64>> {
    let row = sqlx::query(
        "SELECT MAX(sequence_number) AS last FROM chunk_records
         WHERE streaming_event_id = ?1 AND sent = 1",
    )
    .bind(streaming_event_id)
    .fetch_one(pool)
    .await?;
    Ok(row.get::<Option<i64>, _>("last"))
}

/// Compute the cache duration: total content on S3 that has NOT yet been delivered.
/// Only counts sent chunks with sequence_number above the delivery position.
///
/// Returns the raw uncapped value. Earlier versions clamped the result to a
/// hardcoded target when `delivered_up_to == 0`; that hid the real S3 backlog
/// and broke per-event cache_delay overrides (a 60s event still showed 120s).
/// Display-side clamping belongs in the UI, not in this measurement function.
pub async fn get_cache_duration_secs(
    pool: &SqlitePool,
    event_id: i64,
    delivered_up_to: i64,
) -> Result<f64> {
    let row = sqlx::query(
        "SELECT COALESCE(SUM(duration_ms), 0) as total_ms FROM chunk_records
         WHERE streaming_event_id = ?1 AND sent = 1 AND sequence_number > ?2",
    )
    .bind(event_id)
    .bind(delivered_up_to)
    .fetch_one(pool)
    .await?;
    Ok(row.get::<i64, _>("total_ms") as f64 / 1000.0)
}

/// Lag (in seconds) from a specific endpoint's current position to the live edge.
///
/// Semantically: how many seconds of stream content sit between this endpoint's
/// read position (`endpoint_current_chunk_id`) and the most recently uploaded
/// (sent=1) chunk. Used by `delivery_status.rs` to drive the per-endpoint cache
/// bar.
///
/// Differs from `get_cache_duration_secs` which is a global "everything above
/// the consumer" metric used for the host-side cache_duration_secs field.
///
/// Returns 0.0 if no chunks have been sent yet, or if the endpoint is at or
/// past the live edge.
pub async fn get_endpoint_lag_secs(
    pool: &SqlitePool,
    event_id: i64,
    endpoint_current_chunk_id: i64,
) -> Result<f64> {
    let row = sqlx::query(
        "SELECT COALESCE(SUM(duration_ms), 0) AS total_ms FROM chunk_records
         WHERE streaming_event_id = ?1
           AND sent = 1
           AND sequence_number > ?2
           AND sequence_number <= (
             SELECT COALESCE(MAX(sequence_number), 0) FROM chunk_records
             WHERE streaming_event_id = ?1 AND sent = 1
           )",
    )
    .bind(event_id)
    .bind(endpoint_current_chunk_id)
    .fetch_one(pool)
    .await?;
    Ok(row.get::<i64, _>("total_ms") as f64 / 1000.0)
}

/// Find the chunk_id N such that the SUM of duration_ms across sent chunks
/// with sequence_number > N is approximately `target_delay_ms`. The new
/// endpoint joining mid-stream uses this to start at a position where S3
/// already holds `target_delay_ms` of content ahead of it — no rebuild
/// wait. Walks back from the live edge, summing actual chunk durations,
/// until the accumulated total reaches the target. This avoids any
/// hardcoded chunk-cadence assumption: the FLV chunker emits variable
/// durations (700-2000 ms in production), so a constant divisor would
/// undershoot or overshoot the buffer.
///
/// #279: the walk is CLAMPED to the current delivery session. sent=1 rows
/// from PREVIOUS delivery cycles survive in chunk_records (the S3 wipe on
/// Start Delivering deletes objects, never DB rows, and a timed-out wipe —
/// the 2026-06-24 incident — leaves their S3 objects too), so an unclamped
/// walk could cross the session boundary and resolve a start position
/// inside old, already-aired content, replaying it to viewers on the newly
/// added endpoint. The session boundary is the newest delivery_instances
/// row's created_at for this event: chunks with sent_at at/after it were
/// uploaded post-wipe and genuinely belong to the running session. With no
/// instance row (unit tests, no delivery running) the walk is unclamped —
/// the pre-#279 behavior, correct for a single continuous session.
///
/// Returns:
/// - the stepback chunk when the session holds >= `target_delay_ms`;
/// - the earliest SESSION chunk when the session is shorter than the delay
///   (replay everything this session has — continuity policy);
/// - the strict live edge (`MAX(seq)+1`, per #174 never-replay-historical)
///   when the session has no sent chunks at all yet;
/// - 1 on a completely fresh event with no chunks and no instance.
pub async fn compute_live_stepback_start_chunk(
    pool: &SqlitePool,
    event_id: i64,
    target_delay_ms: u64,
) -> Result<i64> {
    if target_delay_ms == 0 {
        // No stepback requested -- caller wants live edge.
        return compute_target_start_chunk(pool, event_id).await;
    }
    // Newest instance row = current delivery session (the Add Endpoint
    // caller guarantees an ACTIVE instance exists; ordering by id keeps
    // this correct even with stale failed/deleted rows before it).
    let session_floor: Option<String> = sqlx::query(
        "SELECT created_at FROM delivery_instances
         WHERE event_id = ?1 ORDER BY id DESC LIMIT 1",
    )
    .bind(event_id)
    .fetch_optional(pool)
    .await?
    .map(|r| r.get("created_at"));

    // NULL sent_at (legacy pre-migration rows) never satisfies `>=`, so
    // legacy rows are treated as previous-cycle — the safe direction.
    let rows = match &session_floor {
        Some(floor) => {
            sqlx::query(
                "SELECT sequence_number, duration_ms FROM chunk_records
                 WHERE streaming_event_id = ?1 AND sent = 1 AND sent_at >= ?2
                 ORDER BY sequence_number DESC",
            )
            .bind(event_id)
            .bind(floor)
            .fetch_all(pool)
            .await?
        }
        None => {
            sqlx::query(
                "SELECT sequence_number, duration_ms FROM chunk_records
                 WHERE streaming_event_id = ?1 AND sent = 1
                 ORDER BY sequence_number DESC",
            )
            .bind(event_id)
            .fetch_all(pool)
            .await?
        }
    };
    let mut accum_ms: u64 = 0;
    let target = target_delay_ms;
    for row in &rows {
        let dur = row.get::<i64, _>("duration_ms").max(0) as u64;
        accum_ms = accum_ms.saturating_add(dur);
        if accum_ms >= target {
            // This row's sequence_number is the first chunk INSIDE the
            // delay window. The new endpoint should start AT this chunk.
            return Ok(row.get::<i64, _>("sequence_number"));
        }
    }
    // Not enough session content to cover the delay -- start from the
    // earliest session chunk. No session chunks at all -> strict live
    // edge (never a fossil; MAX+1 over ALL rows is safe because sequence
    // numbers are monotonic per event and never reset across cycles).
    match rows.last() {
        Some(r) => Ok(r.get::<i64, _>("sequence_number")),
        None => compute_target_start_chunk(pool, event_id).await,
    }
}

/// Total content duration of chunks uploaded to S3 for an event.
/// Only counts chunks with sent = 1. Used for buffer-fill wait.
pub async fn get_sent_duration_ms(pool: &SqlitePool, event_id: i64) -> Result<i64> {
    let row = sqlx::query(
        "SELECT COALESCE(SUM(duration_ms), 0) as total_ms FROM chunk_records
         WHERE streaming_event_id = ?1 AND sent = 1",
    )
    .bind(event_id)
    .fetch_one(pool)
    .await?;
    Ok(row.get::<i64, _>("total_ms"))
}

/// Delete all chunks for a specific streaming event.
/// Used to clear stale chunks when restarting a stream so buffer starts at 0%.
pub async fn delete_chunks_for_event(pool: &SqlitePool, streaming_event_id: i64) -> Result<u64> {
    let result = sqlx::query("DELETE FROM chunk_records WHERE streaming_event_id = ?1")
        .bind(streaming_event_id)
        .execute(pool)
        .await?;
    Ok(result.rows_affected())
}

pub async fn delete_all_chunks(pool: &SqlitePool) -> Result<u64> {
    let result = sqlx::query("DELETE FROM chunk_records")
        .execute(pool)
        .await?;
    Ok(result.rows_affected())
}
