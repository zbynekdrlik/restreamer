use super::*;
use crate::db::{create_memory_pool, run_migrations};
use crate::ui_usage::UsageKind;

const DAY: i64 = 86_400_000;
/// A noon far from any day edge in every time zone the box could have.
const T0: i64 = 1_790_000_000_000;

async fn pool() -> SqlitePool {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    pool
}

fn ev(ts_ms: i64, page: &str, control: &str, kind: UsageKind) -> UsageEvent {
    UsageEvent {
        ts_ms,
        page: page.into(),
        control: control.into(),
        kind,
    }
}

async fn count(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM ui_usage")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_batch_is_stored_and_summarised_per_page_control_and_kind() {
    let pool = pool().await;
    let live = insert_ui_usage_batch(
        &pool,
        &[
            ev(T0, "/", "nav-settings", UsageKind::Click),
            ev(T0 + 3 * DAY, "/", "nav-settings", UsageKind::Click),
            ev(T0 + 3 * DAY + 1000, "/", "nav-settings", UsageKind::Click),
            ev(T0 + DAY, "/settings", "s3-region", UsageKind::Change),
            ev(T0 + DAY, "/settings", "", UsageKind::Page),
        ],
    )
    .await
    .unwrap();
    assert!(!live, "no event is delivering");
    let rows = ui_usage_summary_rows(&pool, 0, i64::MAX).await.unwrap();
    assert_eq!(rows.len(), 3);
    let top = &rows[0];
    assert_eq!(
        (top.page.as_str(), top.control.as_str(), top.kind.as_str()),
        ("/", "nav-settings", "click")
    );
    assert_eq!(top.count, 3);
    assert_eq!(top.days_used, 2);
    assert_eq!(top.first_ms, T0);
    assert_eq!(top.last_ms, T0 + 3 * DAY + 1000);
    assert_eq!(top.live, 0);
    // Ties order by page, control, kind.
    assert_eq!(rows[1].control, "");
    assert_eq!(rows[1].kind, "page");
    assert_eq!(rows[2].control, "s3-region");
    assert_eq!(rows[2].kind, "change");
}

#[tokio::test]
async fn uses_while_an_event_delivers_count_as_live() {
    let pool = pool().await;
    insert_ui_usage_batch(&pool, &[ev(T0, "/", "a", UsageKind::Click)])
        .await
        .unwrap();
    sqlx::query("INSERT INTO streaming_events (name, delivering_activated) VALUES ('Sunday', 1)")
        .execute(&pool)
        .await
        .unwrap();
    let live = insert_ui_usage_batch(
        &pool,
        &[
            ev(T0 + 1, "/", "a", UsageKind::Click),
            ev(T0 + 2, "/", "a", UsageKind::Click),
        ],
    )
    .await
    .unwrap();
    assert!(live);
    let rows = ui_usage_summary_rows(&pool, 0, i64::MAX).await.unwrap();
    assert_eq!(rows[0].count, 3);
    assert_eq!(rows[0].live, 2);
}

#[tokio::test]
async fn the_summary_reads_only_its_window_inclusive() {
    let pool = pool().await;
    insert_ui_usage_batch(
        &pool,
        &[
            ev(T0 - 1, "/", "a", UsageKind::Click),
            ev(T0, "/", "a", UsageKind::Click),
            ev(T0 + 10, "/", "a", UsageKind::Click),
            ev(T0 + 11, "/", "a", UsageKind::Click),
        ],
    )
    .await
    .unwrap();
    let rows = ui_usage_summary_rows(&pool, T0, T0 + 10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].count, 2);
    assert_eq!(rows[0].first_ms, T0);
    assert_eq!(rows[0].last_ms, T0 + 10);
    assert!(
        ui_usage_summary_rows(&pool, T0 + 100, T0 + 200)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn the_prune_deletes_only_older_rows_oldest_first_up_to_its_limit() {
    let pool = pool().await;
    insert_ui_usage_batch(
        &pool,
        &[
            ev(T0 + 3, "/", "c", UsageKind::Click),
            ev(T0 + 1, "/", "a", UsageKind::Click),
            ev(T0 + 2, "/", "b", UsageKind::Click),
            ev(T0 + 5, "/", "keep", UsageKind::Click),
        ],
    )
    .await
    .unwrap();
    assert_eq!(prune_ui_usage(&pool, T0 + 5, 2).await.unwrap(), 2);
    let left: Vec<String> = sqlx::query_scalar("SELECT control FROM ui_usage ORDER BY ts_ms")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(left, vec!["c".to_string(), "keep".to_string()]);
    assert_eq!(prune_ui_usage(&pool, T0 + 5, 10).await.unwrap(), 1);
    assert_eq!(count(&pool).await, 1);
    assert_eq!(prune_ui_usage(&pool, T0 + 5, 10).await.unwrap(), 0);
}

#[tokio::test]
async fn the_migration_is_idempotent_and_keeps_rows() {
    let pool = pool().await;
    insert_ui_usage_batch(&pool, &[ev(T0, "/", "a", UsageKind::Click)])
        .await
        .unwrap();
    sqlx::query("DELETE FROM schema_version WHERE version > 32")
        .execute(&pool)
        .await
        .unwrap();
    run_migrations(&pool).await.unwrap();
    assert_eq!(count(&pool).await, 1);
}
