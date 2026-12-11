//! #457: the dashboard's usage log (fleet rule "UI usage data drives UI
//! layout", airuleset #1225/#1450). The dashboard records every use of
//! every control generically (`leptos-ui/src/usage.rs`: one capture
//! listener per click / change / submit, plus a `page` event per route
//! change) and POSTs batches here; the summary answers, per control, how
//! often, on how many days, first and last use, and how often while an
//! event was delivering. Adding or removing a control is judged from it.
//!
//! Everything here is pure; the table is `db::ui_usage`, the HTTP side is
//! rs-api `ui_usage_handlers`.
//!
//! - **The wire.** `{"events": [{ts_ms, page, control, kind}]}`
//!   ([`UsageBatch`]) to [`INGEST_PATH`]. The server takes it only through
//!   [`parse_batch`]: a typed parse (never `serde_json::Value`), the bounds
//!   of [`check_batch`], every stamp capped at the server's clock. Anything
//!   else is refused whole with [`BATCH_REFUSAL`]. `leptos-ui` mirrors the
//!   shape (it is outside the workspace and wasm-only); the client's own
//!   serialization (`usage.rs` `the_wire_matches_the_server`) is parsed
//!   here by `the_clients_serialized_batch_parses`.
//! - **The summary.** [`SUMMARY_PATH`]`?days=N` ([`parse_days`]) answers a
//!   [`UsageSummary`].

use serde::{Deserialize, Serialize};

/// Where the dashboard sends its batches (POST).
pub const INGEST_PATH: &str = "/api/v1/ui-usage";

/// The summary (GET, `?days=N`).
pub const SUMMARY_PATH: &str = "/api/v1/ui-usage/summary";

/// At most this many events in one batch (the client sends a buffer that
/// reaches it at once).
pub const MAX_EVENTS: usize = 200;

/// A page or a control is at most this many characters (not bytes).
pub const MAX_TEXT_CHARS: usize = 120;

/// How long the log is kept, in days: a yearly action still shows.
pub const RETENTION_DAYS: u32 = 400;

/// One POST deletes at most this many expired rows, so the prune never
/// turns one batch into a long write.
pub const PRUNE_LIMIT: i64 = 500;

const DAY_MS: i64 = 86_400_000;

/// The 400 text of a batch the server does not take (never echoes the body).
pub const BATCH_REFUSAL: &str = "a usage batch is {\"events\": [{\"ts_ms\", \"page\", \"control\", \
     \"kind\"}]}: at most 200 events, ts_ms not negative, page and control at most 120 \
     characters each, kind click, change, submit or page";

/// The 400 text of a `days` that is not 1..=400 (never echoes the value).
pub const DAYS_REFUSAL: &str = "days must be a whole number from 1 to 400";

/// What the operator did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UsageKind {
    Click,
    Change,
    Submit,
    /// The dashboard showed a page (a route change, or the page a load
    /// opened), counted only while the operator could see it.
    Page,
}

impl UsageKind {
    /// The wire / DOM event name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Click => "click",
            Self::Change => "change",
            Self::Submit => "submit",
            Self::Page => "page",
        }
    }
}

/// One recorded use of the dashboard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageEvent {
    /// When, by the browser's clock (UTC unix ms).
    pub ts_ms: i64,
    /// The dashboard's page (its router path: `/`, `/settings`, `/uploads`).
    pub page: String,
    /// The control: the nearest `data-testid`, else `<tag>`; empty for a
    /// [`UsageKind::Page`].
    pub control: String,
    pub kind: UsageKind,
}

/// One POST of the dashboard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageBatch {
    pub events: Vec<UsageEvent>,
}

fn too_long(text: &str) -> bool {
    text.chars().count() > MAX_TEXT_CHARS
}

/// Whether the server takes `batch`: at most [`MAX_EVENTS`] events, no
/// stamp before 1970, page and control at most [`MAX_TEXT_CHARS`]
/// characters each (the kind is one of the four by its type).
pub fn check_batch(batch: &UsageBatch) -> Result<(), &'static str> {
    if batch.events.len() > MAX_EVENTS {
        return Err(BATCH_REFUSAL);
    }
    if batch
        .events
        .iter()
        .any(|event| event.ts_ms < 0 || too_long(&event.page) || too_long(&event.control))
    {
        return Err(BATCH_REFUSAL);
    }
    Ok(())
}

/// The server's read of a POST body at `now_ms`, whatever its content type
/// (a `navigator.sendBeacon` string arrives as `text/plain`): the typed
/// batch, checked, each stamp capped at `now_ms`. A use cannot come after
/// its arrival; a browser clock running ahead would otherwise sit in every
/// summary window and never be pruned.
pub fn parse_batch(body: &[u8], now_ms: i64) -> Result<UsageBatch, &'static str> {
    let mut batch: UsageBatch = serde_json::from_slice(body).map_err(|_| BATCH_REFUSAL)?;
    check_batch(&batch)?;
    for event in &mut batch.events {
        event.ts_ms = event.ts_ms.min(now_ms);
    }
    Ok(batch)
}

/// The summary's window in days: absent = all that is kept
/// ([`RETENTION_DAYS`]), else a whole number 1..=[`RETENTION_DAYS`].
pub fn parse_days(raw: Option<&str>) -> Result<u32, &'static str> {
    let Some(raw) = raw else {
        return Ok(RETENTION_DAYS);
    };
    match raw.trim().parse::<u32>() {
        Ok(days) if (1..=RETENTION_DAYS).contains(&days) => Ok(days),
        _ => Err(DAYS_REFUSAL),
    }
}

/// The first instant of a window of `days` ending at `now_ms`.
pub fn window_start(now_ms: i64, days: u32) -> i64 {
    now_ms - i64::from(days) * DAY_MS
}

/// The cutoff before which rows are pruned at `now_ms`: exactly the window
/// of [`RETENTION_DAYS`].
pub fn prune_cutoff(now_ms: i64) -> i64 {
    window_start(now_ms, RETENTION_DAYS)
}

/// One control on one page, one kind, over the window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRow {
    pub page: String,
    pub control: String,
    pub kind: String,
    pub count: i64,
    /// Distinct days with a use, by the box's local calendar.
    pub days_used: i64,
    pub first_ms: i64,
    pub last_ms: i64,
    /// The uses recorded while a streaming event was delivering: each
    /// batch is flagged when it ARRIVES (up to the client's 10 s flush
    /// after the use), and any delivering event counts, CI's `E2E-Test`
    /// included.
    pub live: i64,
}

/// `GET /api/v1/ui-usage/summary?days=N`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageSummary {
    pub now_ms: i64,
    pub days: u32,
    pub from_ms: i64,
    /// Every event in the window.
    pub events: i64,
    /// The oldest event in the window.
    pub first_ms: Option<i64>,
    /// Most used first.
    pub rows: Vec<UsageRow>,
}

impl UsageSummary {
    /// The summary of `rows` (the window's GROUP BY) at `now_ms`.
    pub fn from_rows(now_ms: i64, days: u32, rows: Vec<UsageRow>) -> Self {
        Self {
            now_ms,
            days,
            from_ms: window_start(now_ms, days),
            events: rows.iter().map(|row| row.count).sum(),
            first_ms: rows.iter().map(|row| row.first_ms).min(),
            rows,
        }
    }
}

#[cfg(test)]
#[path = "ui_usage_tests.rs"]
mod tests;
