//! V31 (#444): the `endpoint_configs` rebuild that lets `service_type` be
//! `CUSTOM_RTMP`. An upgrade from the V30 schema must keep every endpoint
//! row (all columns and ids), its event and template links, and the
//! AUTOINCREMENT high-water mark; a rewound re-run must be a no-op.

use sqlx::sqlite::SqlitePool;

use super::migrations::run_migrations_up_to;
use super::{MAX_SCHEMA_VERSION, create_memory_pool, run_migrations};

type EndpointRow = (
    i64,
    String,
    String,
    String,
    i64,
    i64,
    i64,
    i64,
    String,
    String,
    String,
    Option<i64>,
);

async fn endpoint_rows(pool: &SqlitePool) -> Vec<EndpointRow> {
    sqlx::query_as(
        "SELECT id, alias, service_type, stream_key, enabled, position_last, delivered_bytes, \
         is_fast, created_at, updated_at, pusher, youtube_oauth_id \
         FROM endpoint_configs ORDER BY id",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn links(pool: &SqlitePool, table: &str, owner: &str) -> Vec<(i64, i64)> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {owner}, endpoint_id FROM {table} ORDER BY {owner}, endpoint_id"
    )))
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn exec(pool: &SqlitePool, sql: &str) {
    sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
        .execute(pool)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn insert_custom(pool: &SqlitePool, alias: &str) -> sqlx::Result<i64> {
    sqlx::query_scalar(
        "INSERT INTO endpoint_configs (alias, service_type, stream_key, pusher, rtmp_url) \
         VALUES (?1, 'CUSTOM_RTMP', 'castr-key', 'rust', 'rtmp://fr.castr.io/static') \
         RETURNING id",
    )
    .bind(alias)
    .fetch_one(pool)
    .await
}

/// A V30 database with three endpoints (one deleted, so the AUTOINCREMENT
/// high-water mark is above the highest live id), an OAuth link, and event
/// and template links.
async fn v30_with_data() -> SqlitePool {
    let pool = create_memory_pool().await.unwrap();
    run_migrations_up_to(&pool, 30).await.unwrap();
    for sql in [
        "INSERT INTO endpoint_configs (alias, service_type, stream_key, enabled, position_last, \
         delivered_bytes, is_fast, pusher, created_at, updated_at) VALUES \
         ('YT main', 'YT_RTMP', 'yt-key', 1, 7, 1234, 0, 'rust', '2026-01-01 10:00:00', \
          '2026-02-02 11:00:00')",
        "INSERT INTO endpoint_configs (alias, service_type, stream_key, enabled, is_fast, pusher) \
         VALUES ('FB page', 'FB', 'fb-key', 0, 1, 'rust')",
        "INSERT INTO endpoint_configs (alias, service_type, stream_key) VALUES ('gone', 'VIMEO', 'v')",
        "DELETE FROM endpoint_configs WHERE alias = 'gone'",
        "UPDATE endpoint_configs SET youtube_oauth_id = 1 WHERE alias = 'YT main'",
        "INSERT INTO streaming_events (name) VALUES ('Sunday')",
        "INSERT INTO event_endpoints (event_id, endpoint_id) VALUES (1, 1), (1, 2)",
        "INSERT INTO event_templates (name) VALUES ('Sunday template')",
        "INSERT INTO template_endpoints (template_id, endpoint_id) VALUES (1, 2)",
    ] {
        exec(&pool, sql).await;
    }
    pool
}

#[tokio::test]
async fn v30_rejects_custom_rtmp_so_the_rebuild_is_needed() {
    let pool = v30_with_data().await;
    exec(
        &pool,
        "ALTER TABLE endpoint_configs ADD COLUMN rtmp_url TEXT NOT NULL DEFAULT ''",
    )
    .await;
    let err = insert_custom(&pool, "castr").await.unwrap_err();
    assert!(err.to_string().contains("CHECK"), "{err}");
}

#[tokio::test]
async fn upgrade_from_v30_keeps_rows_links_and_ids() {
    let pool = v30_with_data().await;
    let rows_before = endpoint_rows(&pool).await;
    assert_eq!(rows_before.len(), 2, "precondition");
    let events_before = links(&pool, "event_endpoints", "event_id").await;
    let templates_before = links(&pool, "template_endpoints", "template_id").await;
    assert_eq!(events_before, vec![(1, 1), (1, 2)], "precondition");
    assert_eq!(templates_before, vec![(1, 2)], "precondition");

    run_migrations(&pool).await.unwrap();
    let v: i32 = sqlx::query_scalar("SELECT MAX(version) FROM schema_version")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(v, MAX_SCHEMA_VERSION);

    assert_eq!(endpoint_rows(&pool).await, rows_before);
    assert_eq!(
        links(&pool, "event_endpoints", "event_id").await,
        events_before
    );
    assert_eq!(
        links(&pool, "template_endpoints", "template_id").await,
        templates_before
    );
    let urls: Vec<String> = sqlx::query_scalar("SELECT rtmp_url FROM endpoint_configs")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(urls, vec![String::new(), String::new()]);

    // The deleted endpoint's id 3 is never handed out again.
    let id = insert_custom(&pool, "castr").await.unwrap();
    assert_eq!(id, 4);
    let url: String = sqlx::query_scalar("SELECT rtmp_url FROM endpoint_configs WHERE id = 4")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(url, "rtmp://fr.castr.io/static");

    // The FK links still cascade on the rebuilt table.
    exec(&pool, "DELETE FROM endpoint_configs WHERE id = 2").await;
    assert_eq!(
        links(&pool, "event_endpoints", "event_id").await,
        vec![(1, 1)]
    );
    assert!(
        links(&pool, "template_endpoints", "template_id")
            .await
            .is_empty()
    );

    // No temp table is left behind.
    let leftovers: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE name LIKE '%_v31%'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(leftovers, 0);
}

#[tokio::test]
async fn an_empty_v30_table_upgrades_and_still_rejects_unknown_types() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations_up_to(&pool, 30).await.unwrap();
    run_migrations(&pool).await.unwrap();
    assert_eq!(insert_custom(&pool, "castr").await.unwrap(), 1);
    let err = sqlx::query(
        "INSERT INTO endpoint_configs (alias, service_type, stream_key) VALUES ('x', 'BOGUS', 'k')",
    )
    .execute(&pool)
    .await
    .unwrap_err();
    assert!(err.to_string().contains("CHECK"), "{err}");
}

#[tokio::test]
async fn a_rewound_v31_rerun_keeps_custom_rows_and_links() {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    let id = insert_custom(&pool, "castr").await.unwrap();
    exec(
        &pool,
        "INSERT INTO streaming_events (name) VALUES ('Sunday')",
    )
    .await;
    exec(
        &pool,
        &format!("INSERT INTO event_endpoints (event_id, endpoint_id) VALUES (1, {id})"),
    )
    .await;
    // A column a LATER migration added: a repeated rebuild would drop it.
    exec(
        &pool,
        "ALTER TABLE endpoint_configs ADD COLUMN later_col TEXT",
    )
    .await;
    exec(&pool, "UPDATE endpoint_configs SET later_col = 'kept'").await;

    exec(&pool, "DELETE FROM schema_version WHERE version > 30").await;
    run_migrations(&pool).await.unwrap();

    let (st, url): (String, String) =
        sqlx::query_as("SELECT service_type, rtmp_url FROM endpoint_configs WHERE id = ?1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(st, "CUSTOM_RTMP");
    assert_eq!(url, "rtmp://fr.castr.io/static");
    assert_eq!(
        links(&pool, "event_endpoints", "event_id").await,
        vec![(1, id)]
    );
    let later: String = sqlx::query_scalar("SELECT later_col FROM endpoint_configs WHERE id = ?1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .expect("the guard must skip the rebuild, keeping later columns");
    assert_eq!(later, "kept");
}
