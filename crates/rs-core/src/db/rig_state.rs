//! #463: the rig-service on/off state (V34 table `rig_state`, one row) and
//! the "is an event live" check that refuses an off.

use sqlx::Row;
use sqlx::sqlite::SqlitePool;

use crate::error::Result;
use crate::rig::RigState;

/// The stored state. No row (every box before #463) is `on`; a value the
/// table's CHECK would never let in is treated as `on` too, and logged.
pub async fn get_rig_state(pool: &SqlitePool) -> Result<RigState> {
    let raw: Option<String> = sqlx::query_scalar("SELECT state FROM rig_state WHERE id = 1")
        .fetch_optional(pool)
        .await?;
    Ok(match raw.as_deref() {
        None => RigState::On,
        Some(s) => RigState::parse(s).unwrap_or_else(|| {
            tracing::error!("rig_state holds {s:?}, neither on nor off: treating it as on");
            RigState::On
        }),
    })
}

/// Store `state` (the time is UTC RFC 3339).
pub async fn set_rig_state(pool: &SqlitePool, state: RigState) -> Result<()> {
    sqlx::query(
        "INSERT INTO rig_state (id, state, changed_at) VALUES (1, ?1, ?2)
         ON CONFLICT(id) DO UPDATE SET state = ?1, changed_at = ?2",
    )
    .bind(state.as_str())
    .bind(chrono::Utc::now().to_rfc3339())
    .execute(pool)
    .await?;
    Ok(())
}

/// An event that is receiving or delivering right now: switching off would
/// cut it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveEvent {
    pub id: i64,
    pub name: String,
    pub receiving: bool,
    pub delivering: bool,
}

/// The first (lowest id) event that is receiving or delivering, if any.
pub async fn live_event(pool: &SqlitePool) -> Result<Option<LiveEvent>> {
    let row = sqlx::query(
        "SELECT id, name, receiving_activated, delivering_activated FROM streaming_events
         WHERE receiving_activated = 1 OR delivering_activated = 1 ORDER BY id LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| LiveEvent {
        id: r.get("id"),
        name: r.get("name"),
        receiving: r.get::<i32, _>("receiving_activated") != 0,
        delivering: r.get::<i32, _>("delivering_activated") != 0,
    }))
}
