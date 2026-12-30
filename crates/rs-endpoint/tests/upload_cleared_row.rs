//! #472: a stream (re)start clears the event's chunk rows while the uploader
//! still holds one in an S3 PUT. That PUT lands after the start's S3 wipe, and
//! its key (the OLD numbering) stays in S3. On stream-pp 18.12.2026 such a
//! stray key (3577) became the VPS start chunk of the new session (63), and
//! every output sat in warmup.
//!
//! The mock S3 deletes the chunk rows of the event while it serves the PUT,
//! exactly the restart race, then answers 200. The uploader must notice that
//! its row is gone and DELETE the key it just wrote.
//!
//! Requires the `testing` feature (CI: `cargo test -p rs-endpoint --features testing`).
#![cfg(feature = "testing")]

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::put;
use rs_core::db;
use sqlx::SqlitePool;
use tokio::net::TcpListener;

#[derive(Clone)]
struct MockS3 {
    pool: SqlitePool,
    event_id: i64,
    puts: Arc<Mutex<Vec<String>>>,
    deletes: Arc<Mutex<Vec<String>>>,
}

/// The restart lands while this PUT is in flight: the rows are gone before the
/// 200 reaches the uploader.
async fn handle_put(
    State(s): State<MockS3>,
    Path((_bucket, key)): Path<(String, String)>,
    _body: Bytes,
) -> StatusCode {
    db::delete_chunks_for_event(&s.pool, s.event_id)
        .await
        .expect("clear the event's chunk rows under the PUT");
    s.puts.lock().unwrap().push(key);
    StatusCode::OK
}

async fn handle_delete(
    State(s): State<MockS3>,
    Path((_bucket, key)): Path<(String, String)>,
) -> StatusCode {
    s.deletes.lock().unwrap().push(key);
    StatusCode::NO_CONTENT
}

#[tokio::test]
async fn an_upload_whose_row_was_cleared_under_the_put_deletes_its_key() {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    db::upsert_streaming_event(&pool, "pp-rehearsal")
        .await
        .unwrap();
    let event = db::get_streaming_event(&pool).await.unwrap().unwrap();

    let state = MockS3 {
        pool: pool.clone(),
        event_id: event.id,
        puts: Arc::new(Mutex::new(Vec::new())),
        deletes: Arc::new(Mutex::new(Vec::new())),
    };
    let app = Router::new()
        .route("/{bucket}/{*key}", put(handle_put).delete(handle_delete))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("chunk.flv");
    std::fs::write(&path, b"FLVchunkbytes").unwrap();
    db::insert_chunk(&pool, event.id, path.to_str().unwrap(), 13, "beef", 2000)
        .await
        .unwrap();

    rs_endpoint::testing::run_uploader_until_idle(&pool, &format!("http://{addr}"), "bucket")
        .await
        .expect("uploader driver must reach idle before the deadline");

    let puts = state.puts.lock().unwrap().clone();
    let deletes = state.deletes.lock().unwrap().clone();
    assert_eq!(puts, vec!["test-uuid/pp-rehearsal/1.bin".to_string()]);
    assert_eq!(
        deletes, puts,
        "the key of an upload whose row was cleared under the PUT must be deleted again"
    );
    // Nobody can ask for it any more, so it is not kept either (#459).
    assert!(rs_endpoint::sent_files::read(&path).await.is_err());
}

#[tokio::test]
async fn an_upload_of_a_live_row_keeps_its_key() {
    // The mirror case: nothing cleared the row, so nothing may be deleted.
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    db::upsert_client_profile(&pool, "test-uuid").await.unwrap();
    db::upsert_streaming_event(&pool, "pp-live").await.unwrap();
    let event = db::get_streaming_event(&pool).await.unwrap().unwrap();

    let deletes = Arc::new(Mutex::new(Vec::<String>::new()));
    let puts = Arc::new(Mutex::new(Vec::<String>::new()));
    let (p2, d2) = (puts.clone(), deletes.clone());
    let app = Router::new().route(
        "/{bucket}/{*key}",
        put(
            move |Path((_b, key)): Path<(String, String)>, _body: Bytes| {
                let p2 = p2.clone();
                async move {
                    p2.lock().unwrap().push(key);
                    StatusCode::OK
                }
            },
        )
        .delete(move |Path((_b, key)): Path<(String, String)>| {
            let d2 = d2.clone();
            async move {
                d2.lock().unwrap().push(key);
                StatusCode::NO_CONTENT
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("chunk.flv");
    std::fs::write(&path, b"FLVchunkbytes").unwrap();
    let chunk_id = db::insert_chunk(&pool, event.id, path.to_str().unwrap(), 13, "beef", 2000)
        .await
        .unwrap();

    rs_endpoint::testing::run_uploader_until_idle(&pool, &format!("http://{addr}"), "bucket")
        .await
        .expect("uploader driver must reach idle before the deadline");

    assert_eq!(puts.lock().unwrap().len(), 1, "the chunk is uploaded once");
    assert!(
        deletes.lock().unwrap().is_empty(),
        "a live row's key must stay in S3"
    );
    let sent: i64 = sqlx::query_scalar("SELECT sent FROM chunk_records WHERE id = ?1")
        .bind(chunk_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(sent, 1, "the live row is marked sent");
}
