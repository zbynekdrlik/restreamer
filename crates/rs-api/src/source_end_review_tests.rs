//! Fifth review of #446: the stop and resume rows are never dropped by a
//! full audit channel, a pre-#446 stop row is adopted only while no
//! publisher is back, a stop already in flight ends the window, and boot /
//! the failed reaper never auto-stop while a publisher is connected.

use super::super::{Rig, drain, persist_row, rig};
use super::*;

/// The marker of the rows that fill the audit channel.
const FILLER: &str = "filler";

fn filler() -> AuditRow {
    AuditRow {
        severity: Severity::Info,
        source: Source::Delivery,
        event_id: None,
        instance_id: None,
        endpoint: Some(FILLER.to_string()),
        action: Action::EventStarted,
        detail: serde_json::json!({}),
        ts_override: None,
    }
}

/// One tick with the audit channel full: the writer drains it only 300 ms
/// later (a writer busy with a batch). Returns the rows the tick wrote.
async fn tick_on_a_full_channel(r: &mut Rig, tracker: &mut Tracker, now: Instant) -> Vec<AuditRow> {
    let mut fillers = 0;
    while r.watch.audit_tx.try_send(filler()).is_ok() {
        fillers += 1;
    }
    assert!(fillers > 0, "the channel was not empty before the fill");
    let rx = &mut r.audit_rx;
    let writer = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut rows = Vec::new();
        for _ in 0..fillers {
            rows.push(rx.recv().await.expect("audit channel closed"));
        }
        rows
    };
    let (_, mut rows) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(r.watch.tick(tracker, now), writer)
    })
    .await
    .expect("the tick stalled on the full audit channel");
    rows.extend(drain(&mut r.audit_rx));
    rows.retain(|row| row.endpoint.as_deref() != Some(FILLER));
    rows
}

/// A full audit channel must not lose the stop row: a later boot reads it
/// to stop a delivery whose rig was switched off.
#[tokio::test]
async fn the_stop_row_survives_a_full_audit_channel() {
    let mut r = rig(0).await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    r.watch.tick(&mut tracker, t0).await;

    let rows = tick_on_a_full_channel(&mut r, &mut tracker, t0 + SETTLE).await;

    assert!(
        rows.iter()
            .any(|row| row.action == Action::SourceStoppedDeliberately),
        "the deliberate stop row was dropped by the full channel: {rows:?}"
    );
    r.mock.verify().await;
}

/// A full audit channel must not lose the resume row: without it a later
/// boot takes the old stop for current and stops a wanted delivery.
#[tokio::test]
async fn the_resume_row_survives_a_full_audit_channel() {
    let mut r = rig(0).await;
    persist_row(
        &r.watch.pool,
        r.event_id,
        r.instance_id,
        Action::SourceStoppedDeliberately,
        40,
    )
    .await;
    *r.watch.obs.write().await = None;
    let mut tracker = Tracker::default();
    r.watch.inpoint.set_connected(true);

    let rows = tick_on_a_full_channel(&mut r, &mut tracker, Instant::now()).await;

    assert!(
        rows.iter().any(
            |row| row.action == Action::SourceResumed && row.instance_id == Some(r.instance_id)
        ),
        "the resume row was dropped by the full channel: {rows:?}"
    );
    r.mock.verify().await;
}

/// A `source_stopped_deliberately` row of the release before #446 (no
/// `resume_tracked`), `minutes_ago`.
async fn persist_legacy_stop(r: &Rig, minutes_ago: i64) {
    let (ws, _) = broadcast::channel(4);
    let ts = (Utc::now() - chrono::Duration::minutes(minutes_ago))
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    db::audit::insert_batch(
        &r.watch.pool,
        &[AuditRow {
            severity: Severity::Info,
            source: Source::Delivery,
            event_id: Some(r.event_id),
            instance_id: Some(r.instance_id),
            endpoint: None,
            action: Action::SourceStoppedDeliberately,
            detail: serde_json::json!({ "ended_at_chunk_id": 3 }),
            ts_override: Some(ts),
        }],
        &ws,
    )
    .await
    .unwrap();
}

async fn delivering(r: &Rig) -> bool {
    db::get_streaming_event_by_id(&r.watch.pool, r.event_id)
        .await
        .unwrap()
        .unwrap()
        .delivering_activated
}

/// Upgraded while OBS was already stopped on purpose: the old row is
/// ignored by boot, but with no publisher back the watch adopts it and
/// starts the window at the adoption (never from the old row's time: the
/// deploy restart itself drops the publisher for a few seconds), persisted
/// as a new-shape row. The delivery is stopped one window later.
#[tokio::test]
async fn an_old_stop_with_no_publisher_back_starts_the_window() {
    let mut r = rig(1).await;
    persist_legacy_stop(&r, 3 * 24 * 60).await;
    *r.watch.obs.write().await = None;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();

    r.watch.tick(&mut tracker, t0).await;
    let rows = drain(&mut r.audit_rx);
    let adopted = rows
        .iter()
        .find(|row| row.action == Action::SourceStoppedDeliberately)
        .unwrap_or_else(|| panic!("the old stop was not adopted: {rows:?}"));
    assert_eq!(adopted.instance_id, Some(r.instance_id));
    assert_eq!(adopted.detail["resume_tracked"], true);
    assert_eq!(adopted.detail["ended_at_chunk_id"], 3);

    r.watch
        .tick(&mut tracker, t0 + AFTER - Duration::from_secs(1))
        .await;
    assert!(
        delivering(&r).await,
        "stopped before the adopted window ran out"
    );
    r.watch.tick(&mut tracker, t0 + AFTER).await;
    assert!(
        !delivering(&r).await,
        "an adopted old stop never stopped the delivery"
    );
    r.mock.verify().await;
}

/// Upgraded while OBS publishes: the old stop row is never adopted, also not
/// at a later outage.
#[tokio::test]
async fn an_old_stop_with_the_publisher_back_is_ignored() {
    let mut r = rig(0).await;
    persist_legacy_stop(&r, 3 * 24 * 60).await;
    *r.watch.obs.write().await = None;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();

    r.watch.inpoint.set_connected(true);
    r.watch.tick(&mut tracker, t0).await;
    r.watch.inpoint.set_connected(false);
    r.watch.tick(&mut tracker, t0 + SETTLE).await;
    r.watch
        .tick(&mut tracker, t0 + SETTLE + AFTER + SETTLE)
        .await;

    assert!(
        delivering(&r).await,
        "an old stop row stopped a live delivery"
    );
    let rows = drain(&mut r.audit_rx);
    assert!(
        !rows
            .iter()
            .any(|row| row.action == Action::SourceStoppedDeliberately),
        "an old stop was adopted although the publisher came back: {rows:?}"
    );
    r.mock.verify().await;
}

/// The auto-stop meets a stop already in flight (the operator's Stop): that
/// stop owns the teardown, the window ends instead of retrying every tick.
#[tokio::test]
async fn a_stop_in_flight_ends_the_window() {
    let r = rig(0).await;
    let mut tracker = Tracker::default();
    let t0 = Instant::now();
    r.watch.tick(&mut tracker, t0).await;
    assert_eq!(r.watch.tick(&mut tracker, t0 + SETTLE).await, Some(3));
    let announced = t0 + SETTLE;
    let orch = Arc::clone(&r.watch.auto_stop.as_ref().unwrap().orch);
    let _operator_stop = orch.stops().claim(r.instance_id).expect("claim");

    r.watch.tick(&mut tracker, announced + AFTER).await;

    assert_eq!(
        tracker.ended_for(r.instance_id, announced + AFTER),
        None,
        "the window stays after AlreadyStopping and retries every tick"
    );
    r.mock.verify().await;
}

/// Boot with an old deliberate stop but a publisher already connected: the
/// source is back, the delivery is re-armed (the watch records the resume).
#[tokio::test]
async fn boot_with_a_publisher_connected_never_auto_stops() {
    let b = boot(3 * 24 * 60, 0).await;
    let inpoint = InpointState::new();
    inpoint.set_connected(true);
    b.orch.set_inpoint(inpoint);

    reconcile(&b).await;

    assert!(take_rearmed(&b).await, "boot did not re-arm the delivery");
    assert!(
        flag(&b).await,
        "boot auto-stopped with a publisher connected"
    );
    assert_ne!(row_status(&b).await, "deleted");
    b.mock.verify().await;
}

/// The verdict boot and the failed reaper share: no window over while a
/// publisher is connected.
#[tokio::test]
async fn no_window_over_while_a_publisher_is_connected() {
    let b = boot(3 * 24 * 60, 0).await;
    let inpoint = InpointState::new();
    b.orch.set_inpoint(inpoint.clone());
    assert!(
        b.orch
            .source_end_window_over(b.event_id, b.instance_id)
            .await
            .is_some()
    );
    inpoint.set_connected(true);
    assert_eq!(
        b.orch
            .source_end_window_over(b.event_id, b.instance_id)
            .await,
        None
    );
}
