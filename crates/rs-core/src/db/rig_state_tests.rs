use super::rig_state::*;
use crate::db::{create_memory_pool, create_pool, run_migrations};
use crate::rig::RigState;

async fn pool() -> sqlx::SqlitePool {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    pool
}

#[tokio::test]
async fn no_row_reads_on() {
    assert_eq!(get_rig_state(&pool().await).await.unwrap(), RigState::On);
}

#[tokio::test]
async fn the_state_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restreamer.db");
    {
        let pool = create_pool(&path).await.unwrap();
        run_migrations(&pool).await.unwrap();
        set_rig_state(&pool, RigState::Off).await.unwrap();
        pool.close().await;
    }
    let pool = create_pool(&path).await.unwrap();
    run_migrations(&pool).await.unwrap();
    assert_eq!(get_rig_state(&pool).await.unwrap(), RigState::Off);
    set_rig_state(&pool, RigState::On).await.unwrap();
    assert_eq!(get_rig_state(&pool).await.unwrap(), RigState::On);
    let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM rig_state")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(rows, 1, "one row, updated in place");
}

#[tokio::test]
async fn the_table_refuses_other_values() {
    let pool = pool().await;
    let err = sqlx::query("INSERT INTO rig_state (id, state, changed_at) VALUES (1, 'idle', 'x')")
        .execute(&pool)
        .await;
    assert!(err.is_err());
}

#[tokio::test]
async fn live_event_finds_a_receiving_or_delivering_event() {
    let pool = pool().await;
    assert_eq!(live_event(&pool).await.unwrap(), None);
    sqlx::query("INSERT INTO streaming_events (name) VALUES ('Idle'), ('Sunday'), ('CI')")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        live_event(&pool).await.unwrap(),
        None,
        "idle events are not live"
    );

    sqlx::query("UPDATE streaming_events SET delivering_activated = 1 WHERE name = 'CI'")
        .execute(&pool)
        .await
        .unwrap();
    let ev = live_event(&pool).await.unwrap().unwrap();
    assert_eq!(
        (ev.name.as_str(), ev.receiving, ev.delivering),
        ("CI", false, true)
    );

    sqlx::query("UPDATE streaming_events SET receiving_activated = 1 WHERE name = 'Sunday'")
        .execute(&pool)
        .await
        .unwrap();
    let ev = live_event(&pool).await.unwrap().unwrap();
    assert_eq!(
        (ev.name.as_str(), ev.receiving, ev.delivering),
        ("Sunday", true, false)
    );
}
