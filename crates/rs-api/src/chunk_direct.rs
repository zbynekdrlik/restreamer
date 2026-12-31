//! A chunk the storage does not give out goes to the server directly (#459).
//!
//! The storage can stop answering for one key for minutes, for the upload and
//! for the reading alike, while all other chunks pass (31.12.2026, chunk 141:
//! every output stood). The server names such a chunk
//! (`GET /api/chunks/missing`); this watch reads it from the disk, where it
//! stays for some minutes after its upload (`rs_endpoint::sent_files`), and
//! sends it (`PUT /api/chunks/{id}`).
//!
//! Only a chunk the storage had its turn with goes out this way: the line may
//! be weak, and it carries every chunk already once.

use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::db;
use rs_core::models::DeliveryInstance;
use sqlx::SqlitePool;
use tracing::{debug, info, warn};

/// How often the server is asked.
const TICK: Duration = Duration::from_secs(2);

/// How long ago the chunk's upload must have ended. The server fetches a
/// chunk within a second, a slow one within 3 s.
const GRACE: Duration = Duration::from_secs(5);

/// How many later chunks must have passed a chunk whose upload has not ended.
/// The uploads run side by side, so one or two overtake it on a slow line too.
const PASSED_BY: i64 = 3;

/// How long an upload must hang until one later chunk is enough.
const HUNG: Duration = Duration::from_secs(20);

/// One chunk (5 MB, 12 MB in 4K) over a weak line.
const SEND_TIMEOUT: Duration = Duration::from_secs(30);

pub struct ChunkDirectWatch {
    pub pool: SqlitePool,
    pub audit_tx: tokio::sync::mpsc::Sender<AuditRow>,
    /// rs-delivery's port (8000); tests point it at a mock VPS.
    pub vps_port: u16,
    pub http: reqwest::Client,
    /// The chunks that could not be sent.
    pub failed: HashMap<i64, Failed>,
}

/// A chunk that could not be sent: how often, and when to try again.
pub struct Failed {
    times: u32,
    again_ms: i64,
}

impl Failed {
    fn rests(&self, now_ms: i64) -> bool {
        now_ms < self.again_ms
    }
}

/// The pause after the `times`-th failed send of a chunk: 5 s, 10 s, ... 80 s.
/// A line too weak for it must not get it again and again.
fn pause(times: u32) -> Duration {
    Duration::from_secs(5 << (times - 1).min(4))
}

#[derive(serde::Deserialize)]
struct Missing {
    chunks: Vec<i64>,
}

impl ChunkDirectWatch {
    pub async fn run(mut self) {
        loop {
            tokio::time::sleep(TICK).await;
            self.tick(chrono::Utc::now().timestamp_millis()).await;
        }
    }

    /// Ask the server once and send what it misses. Returns the chunks sent.
    async fn tick(&mut self, now_ms: i64) -> Vec<i64> {
        let began = Instant::now();
        let Ok(Some(event)) = db::get_streaming_event(&self.pool).await else {
            return Vec::new();
        };
        if !event.delivering_activated {
            return Vec::new();
        }
        let Ok(Some(vps)) = db::get_delivery_instance_by_event(&self.pool, event.id).await else {
            return Vec::new();
        };
        let missing = match self.missing(&vps).await {
            Ok(missing) => missing,
            Err(e) => {
                // A server that still starts, or one from before #459.
                debug!("asking the server for missing chunks failed: {e}");
                return Vec::new();
            }
        };
        self.failed.retain(|id, _| missing.contains(id));
        let mut sent = Vec::new();
        for chunk_id in missing {
            let times = match self.failed.get(&chunk_id) {
                Some(failed) if failed.rests(now_ms) => continue,
                Some(failed) => failed.times + 1,
                None => 1,
            };
            match self.send(&vps, event.id, chunk_id, now_ms).await {
                Ok(true) => sent.push(chunk_id),
                Ok(false) => {}
                Err(e) => {
                    let wait = pause(times);
                    warn!(
                        "chunk {chunk_id} cannot be sent to the server directly, \
                         again in {wait:?}: {e}"
                    );
                    let again_ms = now_ms + (began.elapsed() + wait).as_millis() as i64;
                    self.failed.insert(chunk_id, Failed { times, again_ms });
                }
            }
        }
        sent
    }

    fn url(&self, vps: &DeliveryInstance, path: &str) -> String {
        format!("http://{}:{}/api/chunks/{path}", vps.ipv4, self.vps_port)
    }

    async fn missing(&self, vps: &DeliveryInstance) -> anyhow::Result<Vec<i64>> {
        let answer: Missing = self
            .http
            .get(self.url(vps, "missing"))
            .bearer_auth(&vps.auth_token)
            .timeout(Duration::from_secs(5))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(answer.chunks)
    }

    /// `false`: the storage did not have its turn yet, or there is no such
    /// chunk (the server also waits for the one that comes next).
    async fn send(
        &self,
        vps: &DeliveryInstance,
        event_id: i64,
        chunk_id: i64,
        now_ms: i64,
    ) -> anyhow::Result<bool> {
        let turn = db::StorageTurn {
            uploaded_by_ms: now_ms - GRACE.as_millis() as i64,
            passed_by: PASSED_BY,
            begun_by_ms: now_ms - HUNG.as_millis() as i64,
        };
        let Some(chunk) = db::chunk_the_storage_had(&self.pool, event_id, chunk_id, turn).await?
        else {
            return Ok(false);
        };
        let data = rs_endpoint::sent_files::read(Path::new(&chunk.file_path)).await?;
        let bytes = data.len();
        self.http
            .put(self.url(vps, &chunk_id.to_string()))
            .query(&[("duration_ms", chunk.duration_ms)])
            .bearer_auth(&vps.auth_token)
            .timeout(SEND_TIMEOUT)
            .body(data)
            .send()
            .await?
            .error_for_status()?;
        info!(
            "chunk {chunk_id} ({bytes} bytes, uploaded: {}) sent to the server directly, \
             the storage did not give it out (#459)",
            chunk.uploaded
        );
        rs_core::audit::record(
            &self.audit_tx,
            AuditRow {
                severity: Severity::Warn,
                source: Source::Delivery,
                event_id: Some(event_id),
                instance_id: Some(vps.id),
                endpoint: None,
                action: Action::ChunkSentDirectly,
                detail: serde_json::json!({ "chunk_id": chunk_id, "uploaded": chunk.uploaded }),
                ts_override: None,
            },
        );
        Ok(true)
    }
}

#[cfg(test)]
#[path = "chunk_direct_tests.rs"]
mod tests;
