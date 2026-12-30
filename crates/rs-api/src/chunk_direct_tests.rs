use std::path::PathBuf;
use std::time::SystemTime;

use wiremock::matchers::{body_bytes, header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;

/// When the uploads of the rig finish, and a look long after them.
const UPLOADED_MS: i64 = 1_000_000;
const LATER_MS: i64 = UPLOADED_MS + 60_000;

struct Rig {
    watch: ChunkDirectWatch,
    audit_rx: tokio::sync::mpsc::Receiver<AuditRow>,
    vps: MockServer,
    event_id: i64,
    dir: tempfile::TempDir,
}

/// A delivering event and its server, no chunk yet.
async fn rig() -> Rig {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "live").await.unwrap();
    db::set_delivering_activated(&pool, event_id, true)
        .await
        .unwrap();
    let vps = MockServer::start().await;
    db::create_delivery_instance(
        &pool,
        1,
        "rs-delivery-evt1",
        "127.0.0.1",
        "cpx32",
        Some(event_id),
        "vps-token",
    )
    .await
    .unwrap();
    let (audit_tx, audit_rx) = tokio::sync::mpsc::channel(16);
    Rig {
        watch: ChunkDirectWatch {
            pool,
            audit_tx,
            vps_port: vps.address().port(),
            http: reqwest::Client::new(),
            failed: HashMap::new(),
        },
        audit_rx,
        vps,
        event_id,
        dir: tempfile::tempdir().unwrap(),
    }
}

impl Rig {
    /// The next chunk of the event, its file content `chunk <n>`.
    async fn chunk(&self, n: i64) -> (i64, PathBuf) {
        let file = self.dir.path().join(format!("{n}.bin"));
        std::fs::write(&file, format!("chunk {n}")).unwrap();
        let path = file.to_str().unwrap();
        let row = db::insert_chunk(&self.watch.pool, self.event_id, path, 7, "m", 1960 + n)
            .await
            .unwrap();
        (row, file)
    }

    /// The same, already in the storage.
    async fn uploaded(&self, n: i64) {
        let (row, file) = self.chunk(n).await;
        db::record_upload_success(&self.watch.pool, row, UPLOADED_MS, 500)
            .await
            .unwrap();
        rs_endpoint::sent_files::keep(&file, SystemTime::now()).await;
    }

    async fn server_misses(&self, chunks: &[i64]) {
        Mock::given(method("GET"))
            .and(path("/api/chunks/missing"))
            .and(header("authorization", "Bearer vps-token"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "chunks": chunks })),
            )
            .mount(&self.vps)
            .await;
    }

    /// The server takes chunk `n`, exactly once.
    async fn server_takes(&self, n: i64) {
        Mock::given(method("PUT"))
            .and(path(format!("/api/chunks/{n}")))
            .and(query_param("duration_ms", (1960 + n).to_string()))
            .and(header("authorization", "Bearer vps-token"))
            .and(body_bytes(format!("chunk {n}")))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&self.vps)
            .await;
    }
}

/// 31.12.2026, 00:10: confirmed by the storage, but not given out.
#[tokio::test]
async fn an_uploaded_chunk_the_storage_does_not_give_out_goes_to_the_server() {
    let mut r = rig().await;
    r.uploaded(1).await;
    r.uploaded(2).await;
    r.server_misses(&[1]).await;
    r.server_takes(1).await;

    assert_eq!(r.watch.tick(LATER_MS).await, vec![1]);
    let row = r.audit_rx.try_recv().expect("the operator can see it");
    assert_eq!(row.action, Action::ChunkSentDirectly);
    assert_eq!(row.severity, Severity::Warn);
    assert_eq!(row.event_id, Some(r.event_id));
    assert_eq!(
        row.detail,
        serde_json::json!({ "chunk_id": 1, "uploaded": true })
    );
    assert!(r.audit_rx.try_recv().is_err(), "one row a chunk");
}

/// 31.12.2026, 00:07: its upload hung while the later chunks passed.
#[tokio::test]
async fn a_chunk_stuck_in_its_upload_goes_to_the_server() {
    let mut r = rig().await;
    r.chunk(1).await;
    for n in 2..=4 {
        r.uploaded(n).await;
    }
    r.server_misses(&[1]).await;
    r.server_takes(1).await;

    assert_eq!(r.watch.tick(LATER_MS).await, vec![1]);
    assert_eq!(
        r.audit_rx.try_recv().unwrap().detail,
        serde_json::json!({ "chunk_id": 1, "uploaded": false })
    );
}

#[tokio::test]
async fn nothing_is_sent_before_the_storage_had_its_turn() {
    let mut r = rig().await;
    r.uploaded(1).await;
    // Written, waiting for the line; and chunk 3 is not even recorded.
    r.chunk(2).await;
    r.server_misses(&[1, 2, 3]).await;
    // It would take the chunk at once: only the watch holds it back.
    r.server_takes(1).await;
    let grace = GRACE.as_millis() as i64;

    assert_eq!(
        r.watch.tick(UPLOADED_MS + grace - 1).await,
        Vec::<i64>::new()
    );
    assert_eq!(r.watch.tick(UPLOADED_MS + grace).await, vec![1]);
}

#[tokio::test]
async fn a_chunk_that_cannot_be_sent_does_not_hold_back_the_next() {
    let mut r = rig().await;
    for n in 1..=3 {
        r.uploaded(n).await;
    }
    // Chunk 1 is gone from the disk, the server refuses chunk 2.
    std::fs::remove_file(r.dir.path().join("sent/1.bin")).unwrap();
    r.server_misses(&[1, 2, 3]).await;
    Mock::given(method("PUT"))
        .and(path("/api/chunks/2"))
        .respond_with(ResponseTemplate::new(500))
        .expect(1)
        .mount(&r.vps)
        .await;
    r.server_takes(3).await;

    assert_eq!(r.watch.tick(LATER_MS).await, vec![3]);
    assert_eq!(
        r.audit_rx.try_recv().unwrap().detail,
        serde_json::json!({ "chunk_id": 3, "uploaded": true })
    );
    assert!(r.audit_rx.try_recv().is_err());
}

/// On a slow line the uploads run side by side and overtake each other.
#[tokio::test]
async fn a_chunk_two_others_passed_is_still_on_its_way() {
    let mut r = rig().await;
    r.chunk(1).await;
    r.uploaded(2).await;
    r.uploaded(3).await;
    r.server_misses(&[1]).await;
    r.server_takes(1).await;
    assert_eq!(r.watch.tick(LATER_MS).await, Vec::<i64>::new());
    r.uploaded(4).await;
    assert_eq!(r.watch.tick(LATER_MS).await, vec![1]);
}

/// OBS stops, so there are no three later chunks: one is enough when the
/// upload has hung for 20 s.
#[tokio::test]
async fn the_last_chunks_before_a_stop_do_not_wait_for_later_ones() {
    let mut r = rig().await;
    let (row, _) = r.chunk(1).await;
    db::record_upload_attempt(&r.watch.pool, row, UPLOADED_MS)
        .await
        .unwrap();
    r.server_misses(&[1]).await;
    r.server_takes(1).await;
    let hung = UPLOADED_MS + 20_000;
    assert_eq!(
        r.watch.tick(hung).await,
        Vec::<i64>::new(),
        "nothing passed it, the line may be down"
    );
    r.uploaded(2).await;
    assert_eq!(r.watch.tick(hung - 1).await, Vec::<i64>::new());
    assert_eq!(r.watch.tick(hung).await, vec![1]);
}

/// Its upload was given up, so nobody else brings it.
#[tokio::test]
async fn a_chunk_the_storage_refused_goes_to_the_server_at_once() {
    let mut r = rig().await;
    let (row, _) = r.chunk(1).await;
    db::mark_upload_permanently_failed(&r.watch.pool, row)
        .await
        .unwrap();
    r.server_misses(&[1]).await;
    r.server_takes(1).await;
    assert_eq!(r.watch.tick(UPLOADED_MS).await, vec![1]);
}

#[tokio::test]
async fn a_line_too_weak_for_the_chunk_gets_a_pause() {
    let mut r = rig().await;
    r.uploaded(1).await;
    r.server_misses(&[1]).await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&r.vps)
        .await;
    let mut tried = Vec::new();
    // The time a send takes comes on top of the pause, so a due try is a
    // little late here: 5 s after the first, then 10 s after the second.
    for after_ms in [0, 4_999, 9_000, 9_000 + 9_999, 9_000 + 14_000] {
        r.watch.tick(LATER_MS + after_ms).await;
        let all = r.vps.received_requests().await.unwrap();
        tried.push(all.iter().filter(|q| q.method.as_str() == "PUT").count());
    }
    assert_eq!(tried, [1, 1, 2, 2, 3]);
}

#[test]
fn the_pause_doubles_up_to_80_seconds() {
    let secs: Vec<u64> = (1..=7).map(|times| pause(times).as_secs()).collect();
    assert_eq!(secs, [5, 10, 20, 40, 80, 80, 80]);
    let failed = Failed {
        times: 1,
        again_ms: 100,
    };
    assert!(failed.rests(99));
    assert!(!failed.rests(100));
}

#[tokio::test]
async fn the_server_is_asked_only_while_the_event_delivers() {
    let mut r = rig().await;
    r.uploaded(1).await;
    db::set_delivering_activated(&r.watch.pool, r.event_id, false)
        .await
        .unwrap();
    assert_eq!(r.watch.tick(LATER_MS).await, Vec::<i64>::new());
    assert!(r.vps.received_requests().await.unwrap().is_empty());
}

/// A server from before #459 has no such route.
#[tokio::test]
async fn an_older_server_is_left_alone() {
    let mut r = rig().await;
    r.uploaded(1).await;
    assert_eq!(r.watch.tick(LATER_MS).await, Vec::<i64>::new());
}

/// The faults the CI tests make reach the uploader's own flags.
#[tokio::test]
async fn the_test_hooks_set_the_faults_of_the_uploader() {
    use axum::extract::State;
    use axum::http::StatusCode;

    let fault = std::sync::Arc::new(rs_endpoint::upload_fault::UploadFault::default());
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let (ws_tx, _) = tokio::sync::broadcast::channel(16);
    let (audit_tx, _audit_rx) = tokio::sync::mpsc::channel(16);
    let state = crate::state::AppState::new(pool, Default::default(), ws_tx, audit_tx)
        .with_upload_fault(std::sync::Arc::clone(&fault));

    let done = crate::handlers::test_s3_block(State(state.clone())).await;
    assert_eq!((done, fault.is_blocked()), (StatusCode::OK, true));
    let done = crate::handlers::test_s3_unblock(State(state.clone())).await;
    assert_eq!((done, fault.is_blocked()), (StatusCode::OK, false));
    assert!(!fault.take_hold());
    let done = crate::handlers::test_s3_hold_next(State(state)).await;
    assert_eq!((done, fault.take_hold()), (StatusCode::OK, true));
}
