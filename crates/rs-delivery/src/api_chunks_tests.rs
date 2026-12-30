//! #459: the storage does not answer for one chunk; the streaming computer
//! sends it to the server directly and the output goes on.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use tokio::sync::RwLock;
use tower::ServiceExt;

use super::*;
use crate::disk_cache::download_service::FetchedChunk;
use crate::disk_cache::{DiskCache, DiskCacheConfig, S3Backend};
use crate::disk_cache_fetcher::DiskCacheFetcher;
use crate::endpoint_task::ChunkFetcher;

const TOKEN: &str = "vps-token";
/// The chunk whose key does not answer.
const SILENT: i64 = 2;
/// How long the storage lets a GET of it hang before the connection ends.
const HANGS: Duration = Duration::from_secs(20);

/// Gives every chunk out at once but [`SILENT`].
#[derive(Default)]
struct OneSilentKey {
    asked: AtomicU32,
}

#[async_trait::async_trait]
impl S3Backend for OneSilentKey {
    async fn fetch(&self, chunk_id: i64) -> Result<Option<FetchedChunk>, String> {
        if chunk_id == SILENT {
            self.asked.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(HANGS).await;
            return Err("operation timed out".into());
        }
        Ok(Some(FetchedChunk {
            data: vec![0; 64],
            duration_ms: 2000,
            host_emit_ts: None,
            s3_upload_complete_ts: None,
        }))
    }
}

struct Vps {
    state: Arc<AppState>,
    storage: Arc<OneSilentKey>,
    cache: Arc<DiskCache>,
    _dir: tempfile::TempDir,
}

/// A server after `/api/init`.
async fn vps() -> Vps {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(OneSilentKey::default());
    let cache = Arc::new(
        DiskCache::new(
            DiskCacheConfig {
                cache_dir: dir.path().to_path_buf(),
                eviction_interval_secs: 3600,
                ..Default::default()
            },
            storage.clone(),
            "evt".to_string(),
            None,
        )
        .await
        .unwrap(),
    );
    let mut state = AppState::new().await;
    state.auth_token = RwLock::new(Some(TOKEN.to_string()));
    *state.disk_cache.write().await = Some(Arc::clone(&cache));
    Vps {
        state: Arc::new(state),
        storage,
        cache,
        _dir: dir,
    }
}

async fn send(
    state: &Arc<AppState>,
    method: &str,
    uri: &str,
    body: Vec<u8>,
) -> (StatusCode, Vec<u8>) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {TOKEN}"))
        .body(Body::from(body))
        .unwrap();
    let resp = crate::api::router(Arc::clone(state))
        .oneshot(req)
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 16)
        .await
        .unwrap();
    (status, bytes.to_vec())
}

async fn named(state: &Arc<AppState>) -> serde_json::Value {
    let (status, body) = send(state, "GET", "/api/chunks/missing", Vec::new()).await;
    assert_eq!(status, StatusCode::OK);
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn the_output_goes_on_with_a_chunk_handed_over_by_the_streaming_computer() {
    let vps = vps().await;
    // Only now: the server's database cannot open under a stopped clock.
    tokio::time::pause();
    let output = Arc::new(DiskCacheFetcher::new(
        Arc::clone(&vps.cache),
        "yt".to_string(),
        1,
        4,
        60,
        None,
    ));
    assert!(output.fetch_chunk_with_meta(1).await.unwrap().is_some());
    let waiting = tokio::spawn({
        let output = Arc::clone(&output);
        async move { output.fetch_chunk_with_meta(SILENT).await }
    });

    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(
        named(&vps.state).await,
        serde_json::json!({ "chunks": [] }),
        "a slow storage has its time"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        named(&vps.state).await,
        serde_json::json!({ "chunks": [SILENT] })
    );

    let (status, _) = send(
        &vps.state,
        "PUT",
        &format!("/api/chunks/{SILENT}?duration_ms=1966"),
        b"FLV by hand".to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    // The storage hangs on for 14 s more; the output does not wait for it.
    let got = tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .expect("the output must not wait for the storage any more")
        .unwrap();
    assert_eq!(got, Ok(Some((b"FLV by hand".to_vec(), 1966))));
    assert_eq!(named(&vps.state).await, serde_json::json!({ "chunks": [] }));

    // The hanging fetch ends with its error: nothing is lost, nobody asks again.
    tokio::time::sleep(HANGS * 3).await;
    assert_eq!(
        output.fetch_chunk_with_meta(SILENT).await,
        Ok(Some((b"FLV by hand".to_vec(), 1966)))
    );
    assert_eq!(vps.storage.asked.load(Ordering::SeqCst), 1);
}

/// The chunk may arrive just before the output starts to wait for its fetch.
#[tokio::test]
async fn an_output_that_starts_to_wait_too_late_does_not_wait() {
    let vps = vps().await;
    let service = &vps.cache.download_service;
    let fetch = service.kick_chunk(SILENT).await.expect("a fetch starts");
    service
        .take_handed_over(SILENT, b"FLV by hand", 1966)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), service.wait_fetch(SILENT, &fetch))
        .await
        .expect("the chunk is there, the hanging fetch does not matter");
}

#[tokio::test]
async fn a_whole_chunk_fits() {
    let vps = vps().await;
    // axum's own limit is 2 MB, a chunk of our stream has 5.
    let (status, _) = send(
        &vps.state,
        "PUT",
        "/api/chunks/9?duration_ms=2000",
        vec![7; 12 * 1024 * 1024],
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(vps.cache.download_service.get_duration(9).await, Some(2000));
}

#[tokio::test]
async fn a_handover_without_content_duration_or_event_is_refused() {
    let vps = vps().await;
    for (uri, body) in [
        ("/api/chunks/9?duration_ms=2000", &b""[..]),
        ("/api/chunks/9", b"FLV"),
    ] {
        let (status, _) = send(&vps.state, "PUT", uri, body.to_vec()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
    }

    *vps.state.disk_cache.write().await = None;
    assert_eq!(named(&vps.state).await, serde_json::json!({ "chunks": [] }));
    let (status, _) = send(
        &vps.state,
        "PUT",
        "/api/chunks/9?duration_ms=2000",
        b"FLV".to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn a_stranger_can_neither_ask_nor_send() {
    let vps = vps().await;
    for (method, uri) in [
        ("GET", "/api/chunks/missing"),
        ("PUT", "/api/chunks/9?duration_ms=2000"),
    ] {
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::from("FLV"))
            .unwrap();
        let resp = crate::api::router(Arc::clone(&vps.state))
            .oneshot(req)
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{method} {uri}");
    }
}
