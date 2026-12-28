//! #83: what the grammar check found (V35 table `text_checks`, one row per
//! text, so an unchanged text is never checked again) and the words the
//! operator put aside (`text_check_ignored`).

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use sqlx::sqlite::SqlitePool;

use crate::error::Result;
use crate::text_check::Mistake;

/// The mistakes of the text `hash`; `None` when it was never checked. A row
/// this version cannot read counts as never checked.
pub async fn get_text_check(pool: &SqlitePool, hash: &str) -> Result<Option<Vec<Mistake>>> {
    let row: Option<String> =
        sqlx::query_scalar("SELECT mistakes FROM text_checks WHERE text_hash = ?")
            .bind(hash)
            .fetch_optional(pool)
            .await?;
    Ok(row.and_then(|json| serde_json::from_str(&json).ok()))
}

/// Store the result of the text `hash`, checked at `at`.
pub async fn put_text_check(
    pool: &SqlitePool,
    hash: &str,
    mistakes: &[Mistake],
    at: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "INSERT OR REPLACE INTO text_checks (text_hash, mistakes, checked_ms) VALUES (?, ?, ?)",
    )
    .bind(hash)
    .bind(serde_json::to_string(mistakes)?)
    .bind(at.timestamp_millis())
    .execute(pool)
    .await?;
    Ok(())
}

/// Delete the results older than `before`; returns how many.
pub async fn prune_text_checks(pool: &SqlitePool, before: DateTime<Utc>) -> Result<u64> {
    let done = sqlx::query("DELETE FROM text_checks WHERE checked_ms < ?")
        .bind(before.timestamp_millis())
        .execute(pool)
        .await?;
    Ok(done.rows_affected())
}

/// The operator says `wrong` is no mistake, in any text and any case.
pub async fn ignore_in_text_check(pool: &SqlitePool, wrong: &str) -> Result<()> {
    sqlx::query("INSERT OR IGNORE INTO text_check_ignored (wrong) VALUES (?)")
        .bind(wrong.to_lowercase())
        .execute(pool)
        .await?;
    Ok(())
}

/// `mistakes` without the ones the operator put aside.
pub async fn without_ignored(pool: &SqlitePool, mistakes: Vec<Mistake>) -> Result<Vec<Mistake>> {
    let ignored: HashSet<String> = sqlx::query_scalar("SELECT wrong FROM text_check_ignored")
        .fetch_all(pool)
        .await?
        .into_iter()
        .collect();
    Ok(mistakes
        .into_iter()
        .filter(|m| !ignored.contains(&m.wrong.to_lowercase()))
        .collect())
}

#[cfg(test)]
#[path = "text_check_tests.rs"]
mod tests;
