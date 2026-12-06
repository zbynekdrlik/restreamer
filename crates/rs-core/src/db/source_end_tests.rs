use super::*;
use crate::db;

async fn instance() -> (SqlitePool, i64) {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let event_id = db::upsert_streaming_event(&pool, "e").await.unwrap();
    let id = db::create_delivery_instance(&pool, 1, "n", "127.0.0.1", "cpx22", Some(event_id), "t")
        .await
        .unwrap();
    (pool, id)
}

/// A new instance has no source end; a written one reads back exactly, and
/// clearing it leaves none.
#[tokio::test]
async fn the_source_end_round_trips_and_clears() {
    let (pool, id) = instance().await;
    assert_eq!(
        get_delivery_instance_source_end(&pool, id).await.unwrap(),
        None
    );

    let mark = SourceEndMark {
        at: DateTime::parse_from_rfc3339("2026-12-02T19:37:52.250Z")
            .unwrap()
            .with_timezone(&Utc),
        chunk_id: 6028,
    };
    assert!(
        set_delivery_instance_source_end(&pool, id, Some(mark))
            .await
            .unwrap()
    );
    assert_eq!(
        get_delivery_instance_source_end(&pool, id).await.unwrap(),
        Some(mark)
    );

    assert!(
        set_delivery_instance_source_end(&pool, id, None)
            .await
            .unwrap()
    );
    assert_eq!(
        get_delivery_instance_source_end(&pool, id).await.unwrap(),
        None
    );
}

/// A missing row writes nothing and reads as none.
#[tokio::test]
async fn a_missing_instance_has_no_source_end() {
    let (pool, id) = instance().await;
    let mark = SourceEndMark {
        at: Utc::now(),
        chunk_id: 1,
    };
    assert!(
        !set_delivery_instance_source_end(&pool, id + 1, Some(mark))
            .await
            .unwrap()
    );
    assert_eq!(
        get_delivery_instance_source_end(&pool, id + 1)
            .await
            .unwrap(),
        None
    );
}

/// A time that does not parse is none, never a guess.
#[tokio::test]
async fn an_unreadable_time_is_none() {
    let (pool, id) = instance().await;
    sqlx::query(
        "UPDATE delivery_instances SET source_ended_at = 'garbage', source_ended_chunk_id = 3 \
         WHERE id = ?1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        get_delivery_instance_source_end(&pool, id).await.unwrap(),
        None
    );
}
