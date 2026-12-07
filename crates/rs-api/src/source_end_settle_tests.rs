//! #446: how the source-end watch settles one hand-off (the grace edge, a
//! row a stop owns, an event that no longer delivers), and how it reconciles
//! the row's end when the desired end belongs to an older instance.

use chrono::Utc;

use super::*;
use crate::source_end_auto_stop::{HANDOFF_GRACE, Handoff, HandoffKind};

/// Hand the rig's instance to the watch at `at` (as boot does).
fn hand_off(r: &Rig, at: Instant) {
    orch_of(r).source_end_handoffs().insert(
        r.instance_id,
        Handoff {
            event_id: r.event_id,
            at,
            kind: HandoffKind::Boot,
        },
    );
}

/// One settle pass at `now`, no publisher connected.
async fn settle(r: &Rig, now: Instant) {
    let auto = r.watch.auto_stop.as_ref().unwrap();
    tokio::time::timeout(
        Duration::from_secs(60),
        auto.settle_handoffs(&r.watch.audit_tx, now, Utc::now(), false),
    )
    .await
    .expect("settling the hand-offs stalled");
}

fn handed_off(r: &Rig) -> bool {
    orch_of(r).source_end_handoffs().contains(r.instance_id)
}

async fn set_status(r: &Rig, status: &str) {
    db::update_delivery_instance_status(&r.watch.pool, r.instance_id, status)
        .await
        .unwrap();
}

#[test]
fn handoffs_contains_only_what_was_handed_over_and_not_removed() {
    let handoffs = crate::source_end_auto_stop::Handoffs::default();
    assert!(!handoffs.contains(1));
    let h = Handoff {
        event_id: 7,
        at: Instant::now(),
        kind: HandoffKind::FailedReaper,
    };
    handoffs.insert(1, h);
    assert!(handoffs.contains(1));
    assert!(!handoffs.contains(2));
    assert_eq!(handoffs.remove(1), Some(h));
    assert!(!handoffs.contains(1));
}

/// The grace ends at exactly [`HANDOFF_GRACE`]: one millisecond before it
/// the hand-off is untouched, at it the hand-off is settled (here: the row
/// is gone, so it is dropped).
#[tokio::test]
async fn a_hand_off_is_settled_from_the_grace_on_not_before() {
    let r = rig(0).await;
    set_status(&r, "deleted").await;
    let t0 = Instant::now();
    hand_off(&r, t0);

    settle(&r, t0 + HANDOFF_GRACE - Duration::from_millis(1)).await;
    assert!(handed_off(&r), "settled inside the grace");

    settle(&r, t0 + HANDOFF_GRACE).await;
    assert!(!handed_off(&r), "not settled at the end of the grace");
    r.mock.verify().await;
}

/// A `stopping` row belongs to a stop (or the orphaned-stop sweep): the
/// hand-off is dropped and the watch never tears it down itself, even with
/// an end long past the window.
#[tokio::test]
async fn a_stopping_row_is_dropped_not_stopped_by_the_watch() {
    let mut r = rig(0).await;
    set_status(&r, "stopping").await;
    persist_end(&r.watch.pool, r.instance_id, 3 * 60).await;
    let t0 = Instant::now();
    hand_off(&r, t0);

    settle(&r, t0 + HANDOFF_GRACE + Duration::from_secs(1)).await;

    assert!(!handed_off(&r));
    assert_eq!(instance_status(&r).await, "stopping");
    let rows = drain(&mut r.audit_rx);
    assert!(
        !rows.iter().any(
            |row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd
                || row.action == Action::VpsDeleted
        ),
        "{rows:?}"
    );
    r.mock.verify().await;
}

/// The event no longer delivers (the operator stopped it): the hand-off is
/// dropped, the instance is not stopped by the watch.
#[tokio::test]
async fn a_hand_off_of_an_event_that_no_longer_delivers_is_dropped() {
    let mut r = rig(0).await;
    set_status(&r, "failed").await;
    db::update_streaming_event_flags(&r.watch.pool, r.event_id, true, false)
        .await
        .unwrap();
    persist_end(&r.watch.pool, r.instance_id, 3 * 60).await;
    let t0 = Instant::now();
    hand_off(&r, t0);

    settle(&r, t0 + HANDOFF_GRACE + Duration::from_secs(1)).await;

    assert!(!handed_off(&r));
    assert_eq!(instance_status(&r).await, "failed");
    assert!(!delivering(&r).await);
    let rows = drain(&mut r.audit_rx);
    assert!(
        !rows
            .iter()
            .any(|row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd),
        "{rows:?}"
    );
    r.mock.verify().await;
}

/// The desired end of an OLDER instance is dropped, never written onto the
/// event's newer instance (an operator restart started a new one).
#[tokio::test]
async fn a_desired_end_of_an_older_instance_is_not_written_to_the_newer_one() {
    let r = rig(0).await;
    let newer = db::create_delivery_instance(
        &r.watch.pool,
        HETZNER_ID + 1,
        "rs-delivery-evt9396-b",
        "127.0.0.1",
        "cpx42",
        Some(r.event_id),
        "vps-token",
    )
    .await
    .unwrap();
    let mut tracker = Tracker::default();
    let mark = db::SourceEndMark {
        at: Utc::now(),
        chunk_id: 3,
    };
    tracker.want(r.event_id, r.instance_id, Some(mark));

    let read = r.watch.reconcile_mark(&mut tracker, newer).await;

    assert_eq!(read, Ok(None));
    assert_eq!(tracker.desired, None);
    assert_eq!(
        db::get_delivery_instance_source_end(&r.watch.pool, newer)
            .await
            .unwrap(),
        None,
        "the older instance's end was written onto the newer one"
    );
    assert_eq!(
        db::get_delivery_instance_source_end(&r.watch.pool, r.instance_id)
            .await
            .unwrap(),
        None
    );
}
