//! The second way for a chunk (#459): `GET /api/chunks/missing` names the
//! chunks the storage does not give out, `PUT /api/chunks/{id}` takes one from
//! the streaming computer. See `disk_cache/missing.rs`.

use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use crate::AppState;

/// Larger than any chunk: the chunker closes one at 50 MB.
pub const MAX_CHUNK_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Serialize)]
pub struct MissingChunks {
    pub chunks: Vec<i64>,
}

/// The chunks an output needs and the storage did not give out in time.
pub async fn missing(State(state): State<Arc<AppState>>) -> Json<MissingChunks> {
    let chunks = match state.disk_cache.read().await.as_ref() {
        Some(cache) => cache.missing_chunks(),
        None => Vec::new(),
    };
    Json(MissingChunks { chunks })
}

#[derive(Debug, Deserialize)]
pub struct Chunk {
    pub duration_ms: i64,
}

/// 204: the chunk is on disk, as if the storage had given it out. 409 before
/// `/api/init` built the event's cache, 400 without content.
pub async fn hand_over(
    State(state): State<Arc<AppState>>,
    Path(chunk_id): Path<i64>,
    Query(chunk): Query<Chunk>,
    data: Bytes,
) -> StatusCode {
    let Some(cache) = state.disk_cache.read().await.clone() else {
        return StatusCode::CONFLICT;
    };
    if data.is_empty() {
        return StatusCode::BAD_REQUEST;
    }
    match cache
        .download_service
        .take_handed_over(chunk_id, &data, chunk.duration_ms)
        .await
    {
        Ok(()) => {
            tracing::warn!(
                chunk_id,
                bytes = data.len(),
                "the storage did not give the chunk out; the streaming computer sent it (#459)"
            );
            StatusCode::NO_CONTENT
        }
        Err(e) => {
            tracing::error!(chunk_id, "the handed over chunk cannot be written: {e}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

#[cfg(test)]
#[path = "api_chunks_tests.rs"]
mod tests;
