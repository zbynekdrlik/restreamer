//! #446 architecture rework: the source end lives on the instance row
//! (`delivery_instances.source_ended_at` / `source_ended_chunk_id`), the
//! watch reconciles its desired state to it every tick, boot and the failed
//! reaper only hand an instance over (60 s grace for a reconnecting
//! publisher), an upgrade adopts a stopped OBS output, and `AlreadyStopping`
//! keeps the window.

use chrono::Utc;

use super::*;
use crate::source_end_auto_stop::HANDOFF_GRACE;

fn minutes(m: i64) -> chrono::Duration {
    chrono::Duration::minutes(m)
}

/// Just past the hand-off / start grace.
fn past_grace() -> Duration {
    HANDOFF_GRACE + Duration::from_secs(1)
}

async fn mark(r: &Rig) -> Option<db::SourceEndMark> {
    db::get_delivery_instance_source_end(&r.watch.pool, r.instance_id)
        .await
        .unwrap()
}

async fn set_mark(r: &Rig, ago: chrono::Duration) {
    let mark = db::SourceEndMark {
        at: Utc::now() - ago,
        chunk_id: 3,
    };
    assert!(
        db::set_delivery_instance_source_end(&r.watch.pool, r.instance_id, Some(mark))
            .await
            .unwrap()
    );
}

async fn set_obs(r: &Rig, state: Option<ObsState>) {
    *r.watch.app.write().await = state.map(|s| Arc::new(BroadcastClient::Fixed(s)));
}

/// OBS in `state`. A STOPPED is the operator's Stop (reached through
/// STOPPING, #408), the only STOPPED that may adopt a source end.
fn obs_output(state: &str) -> ObsState {
    ObsState {
        connected: true,
        output_state: Some(state.to_string()),
        stopped_deliberately: state == "OBS_WEBSOCKET_OUTPUT_STOPPED",
        ..ObsState::default()
    }
}

/// Every write of the source end fails until [`unblock_mark_writes`].
async fn block_mark_writes(r: &Rig) {
    sqlx::query(
        "CREATE TRIGGER block_mark BEFORE UPDATE OF source_ended_at ON delivery_instances \
         BEGIN SELECT RAISE(ABORT, 'injected source end write failure'); END",
    )
    .execute(&r.watch.pool)
    .await
    .unwrap();
}

async fn unblock_mark_writes(r: &Rig) {
    sqlx::query("DROP TRIGGER block_mark")
        .execute(&r.watch.pool)
        .await
        .unwrap();
}

async fn set_delivering_status(r: &Rig) {
    db::update_delivery_instance_status(&r.watch.pool, r.instance_id, "delivering")
        .await
        .unwrap();
}

async fn boot_reconcile(r: &Rig) {
    let orch = orch_of(r);
    tokio::time::timeout(
        Duration::from_secs(60),
        orch.reconcile_delivery_on_boot(broadcast::channel(16).0),
    )
    .await
    .expect("boot reconcile stalled")
    .unwrap();
    tokio::time::timeout(Duration::from_secs(60), orch.join_background_stops())
        .await
        .expect("a background stop stalled");
}

/// The task boot (or a hand-off) re-armed, if any (aborted: no real VPS).
async fn take_rearmed(r: &Rig) -> bool {
    match orch_of(r)
        .poll_handles()
        .lock()
        .await
        .remove(&r.instance_id)
    {
        Some(h) => {
            h.abort();
            true
        }
        None => false,
    }
}

/// The announced stop is persisted on the instance row, and a fresh tracker
/// (a host restart; OBS knows nothing of the old stop) resumes the window
/// from the row's time, not from the restart.
#[tokio::test]
async fn the_mark_survives_a_restart_and_the_window_resumes_from_it() {
    let r = rig(1).await;
    let wall0 = Utc::now();
    let t0 = Instant::now();
    let mut tracker = Tracker::default();
    r.watch.tick_at(&mut tracker, t0, wall0).await;
    assert_eq!(
        r.watch.tick_at(&mut tracker, t0 + SETTLE, wall0).await,
        Some(3)
    );
    assert_eq!(
        mark(&r).await,
        Some(db::SourceEndMark {
            at: wall0,
            chunk_id: 3
        }),
        "the accepted end is not on the instance row"
    );

    set_obs(&r, None).await;
    let mut tracker = Tracker::default();
    let t1 = t0 + Duration::from_secs(5);
    r.watch.tick_at(&mut tracker, t1, wall0 + minutes(20)).await;
    r.watch
        .tick_at(
            &mut tracker,
            t1 + Duration::from_secs(120),
            wall0 + minutes(29),
        )
        .await;
    assert_ne!(
        instance_status(&r).await,
        "deleted",
        "stopped before the window"
    );
    r.watch
        .tick_at(
            &mut tracker,
            t1 + Duration::from_secs(180),
            wall0 + minutes(30),
        )
        .await;
    assert_eq!(instance_status(&r).await, "deleted");
    assert!(!delivering(&r).await);
    r.mock.verify().await;
}

/// A failed write of the source end heals on the next tick, with the time
/// the VPS accepted the end (not the time of the healing write).
#[tokio::test]
async fn a_failed_mark_write_heals_on_the_next_tick() {
    let r = rig(0).await;
    block_mark_writes(&r).await;
    let wall0 = Utc::now();
    let t0 = Instant::now();
    let mut tracker = Tracker::default();
    r.watch.tick_at(&mut tracker, t0, wall0).await;
    assert_eq!(
        r.watch.tick_at(&mut tracker, t0 + SETTLE, wall0).await,
        Some(3)
    );
    assert_eq!(mark(&r).await, None);

    unblock_mark_writes(&r).await;
    r.watch
        .tick_at(
            &mut tracker,
            t0 + SETTLE * 2,
            wall0 + chrono::Duration::seconds(4),
        )
        .await;
    assert_eq!(
        mark(&r).await,
        Some(db::SourceEndMark {
            at: wall0,
            chunk_id: 3
        })
    );
    r.mock.verify().await;
}

/// A publisher that connects clears the source end; a failed clear heals on
/// the next tick of the same connect.
#[tokio::test]
async fn a_resume_clears_the_mark_and_a_failed_clear_heals() {
    let r = rig(0).await;
    let wall0 = Utc::now();
    let t0 = Instant::now();
    let mut tracker = Tracker::default();
    r.watch.tick_at(&mut tracker, t0, wall0).await;
    r.watch.tick_at(&mut tracker, t0 + SETTLE, wall0).await;
    assert!(mark(&r).await.is_some());

    block_mark_writes(&r).await;
    r.watch.inpoint.set_connected(true);
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE * 2, wall0 + minutes(1))
        .await;
    assert!(
        mark(&r).await.is_some(),
        "the injected failure did not bite"
    );
    unblock_mark_writes(&r).await;
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE * 3, wall0 + minutes(1))
        .await;
    assert_eq!(mark(&r).await, None, "the resume did not clear the mark");
    r.mock.verify().await;
}

/// Boot after the window with a publisher reconnecting inside the grace (a
/// deploy restart while OBS streams): boot neither stops nor re-inits the
/// VPS, the publisher re-arms it, and the delivery stays.
#[tokio::test]
async fn boot_with_an_old_mark_and_a_publisher_back_inside_the_grace_keeps_the_delivery() {
    let r = rig(0).await;
    set_delivering_status(&r).await;
    set_mark(&r, minutes(3 * 24 * 60)).await;
    set_obs(&r, None).await;
    orch_of(&r).set_inpoint(r.watch.inpoint.clone());
    // The re-armed poll_and_init waits on Hetzner (the test aborts it); a
    // 404 would fail it at once and mark the row `failed`.
    Mock::given(method("GET"))
        .and(path(format!("/servers/{HETZNER_ID}")))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(600)))
        .mount(&r.mock)
        .await;

    boot_reconcile(&r).await;
    assert_eq!(instance_status(&r).await, "delivering");
    assert!(
        !take_rearmed(&r).await,
        "boot re-armed (re-inited) a delivery whose source ended long ago"
    );

    let t0 = Instant::now();
    let mut tracker = Tracker::default();
    r.watch.tick_at(&mut tracker, t0, Utc::now()).await;
    r.watch.inpoint.set_connected(true);
    r.watch
        .tick_at(&mut tracker, t0 + Duration::from_secs(30), Utc::now())
        .await;
    assert!(
        take_rearmed(&r).await,
        "the publisher came back but the handed-off delivery was not re-armed"
    );
    assert_eq!(mark(&r).await, None);

    r.watch.inpoint.set_connected(false);
    r.watch
        .tick_at(&mut tracker, t0 + past_grace() * 2, Utc::now())
        .await;
    r.watch
        .tick_at(&mut tracker, t0 + Duration::from_secs(600), Utc::now())
        .await;
    assert_eq!(instance_status(&r).await, "delivering");
    assert!(delivering(&r).await);
    r.mock.verify().await;
}

/// The 2.12. case: boot 3 days after the deliberate stop, no publisher.
/// Boot stops nothing inline; the watch stops the delivery once the grace
/// after the hand-off is over.
#[tokio::test]
async fn boot_with_an_old_mark_and_no_publisher_stops_after_the_grace() {
    let mut r = rig(1).await;
    set_delivering_status(&r).await;
    set_mark(&r, minutes(3 * 24 * 60)).await;
    set_obs(&r, None).await;
    orch_of(&r).set_inpoint(r.watch.inpoint.clone());

    boot_reconcile(&r).await;
    assert_eq!(
        instance_status(&r).await,
        "delivering",
        "boot stopped inline"
    );
    assert!(!take_rearmed(&r).await);

    let mut tracker = Tracker::default();
    r.watch
        .tick_at(
            &mut tracker,
            Instant::now() + Duration::from_secs(5),
            Utc::now(),
        )
        .await;
    assert_eq!(
        instance_status(&r).await,
        "delivering",
        "stopped inside the grace"
    );

    r.watch
        .tick_at(&mut tracker, Instant::now() + past_grace(), Utc::now())
        .await;
    assert_eq!(instance_status(&r).await, "deleted");
    assert!(!delivering(&r).await);
    let rows = drain(&mut r.audit_rx);
    let auto = rows
        .iter()
        .find(|row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd)
        .unwrap_or_else(|| panic!("no auto-stop row: {rows:?}"));
    assert_eq!(auto.detail["trigger"], "boot");
    r.mock.verify().await;
}

/// Upgrade while OBS is already stopped (no mark, no publisher since the
/// watch started, OBS output STOPPED): the instance is adopted, the window
/// starts now.
#[tokio::test]
async fn a_stopped_obs_output_is_adopted() {
    let r = rig(0).await;
    set_delivering_status(&r).await;
    set_obs(&r, Some(obs_output("OBS_WEBSOCKET_OUTPUT_STOPPED"))).await;
    let wall0 = Utc::now();
    let t0 = Instant::now();
    let mut tracker = Tracker::default();
    r.watch.tick_at(&mut tracker, t0, wall0).await;
    r.watch.tick_at(&mut tracker, t0 + SETTLE, wall0).await;
    assert_eq!(
        mark(&r).await,
        Some(db::SourceEndMark {
            at: wall0,
            chunk_id: 3
        }),
        "a stopped OBS output with no publisher was not adopted"
    );
    r.mock.verify().await;
}

/// OBS reconnecting (an outage) or unknown is never adopted; the next tick
/// re-checks and adopts once OBS reports its output stopped.
#[tokio::test]
async fn a_reconnecting_or_unknown_obs_is_not_adopted_until_it_reports_stopped() {
    let r = rig(0).await;
    set_delivering_status(&r).await;
    set_obs(&r, Some(obs_output("OBS_WEBSOCKET_OUTPUT_RECONNECTING"))).await;
    let wall0 = Utc::now();
    let t0 = Instant::now();
    let mut tracker = Tracker::default();
    r.watch.tick_at(&mut tracker, t0, wall0).await;
    r.watch.tick_at(&mut tracker, t0 + SETTLE, wall0).await;
    assert_eq!(mark(&r).await, None, "a reconnecting OBS was adopted");

    set_obs(&r, None).await;
    r.watch.tick_at(&mut tracker, t0 + SETTLE * 2, wall0).await;
    set_obs(&r, Some(ObsState::default())).await;
    r.watch.tick_at(&mut tracker, t0 + SETTLE * 3, wall0).await;
    assert_eq!(mark(&r).await, None, "an unknown OBS was adopted");

    // STOPPED straight from RECONNECTING (OBS gave up: an outage) is not the
    // operator's Stop.
    let mut outage = obs_output("OBS_WEBSOCKET_OUTPUT_STOPPED");
    outage.stopped_deliberately = false;
    set_obs(&r, Some(outage)).await;
    r.watch.tick_at(&mut tracker, t0 + SETTLE * 3, wall0).await;
    assert_eq!(mark(&r).await, None, "an outage STOPPED was adopted");

    set_obs(&r, Some(obs_output("OBS_WEBSOCKET_OUTPUT_STOPPED"))).await;
    let wall1 = wall0 + minutes(1);
    r.watch.tick_at(&mut tracker, t0 + SETTLE * 4, wall1).await;
    assert_eq!(mark(&r).await.map(|m| m.at), Some(wall1));
    r.mock.verify().await;
}

/// streamer ended the broadcast while restreamer was away: the server is told
/// and the window begins. Asked for again before the publisher is back, the
/// end is cleared, so the delivery is not stopped under a new broadcast, and
/// withdrawn from the server, where a gap is an outage again.
#[tokio::test]
async fn an_end_of_streamer_is_kept_until_it_is_asked_for_again() {
    let r = rig(0).await;
    let null = serde_json::json!({ "ended_at_chunk_id": null });
    wiremock::Mock::given(wiremock::matchers::path("/api/source"))
        .and(wiremock::matchers::body_json(&null))
        .respond_with(wiremock::ResponseTemplate::new(503))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&r.mock)
        .await;
    let end = serde_json::json!({ "ended_at_chunk_id": 3 });
    let after_the_delivery_began = Instant::now() + Duration::from_secs(10);
    let streamer = |wanted: bool| ObsState {
        connected: true,
        wanted: Some(wanted),
        stopped_deliberately: !wanted,
        stopped_at: (!wanted).then_some(after_the_delivery_began),
        ..ObsState::of(rs_core::broadcast::BroadcastApp::Streamer)
    };
    set_delivering_status(&r).await;
    set_obs(&r, Some(streamer(false))).await;
    let wall0 = Utc::now() + minutes(1);
    let t0 = Instant::now() + Duration::from_secs(60);
    let wall = |n: u32| wall0 + SETTLE * n;
    let mut tracker = Tracker::default();
    r.watch.tick_at(&mut tracker, t0, wall(0)).await;
    let told = r.watch.tick_at(&mut tracker, t0 + SETTLE, wall(1)).await;
    assert_eq!(told, Some(3));
    assert_eq!(mark(&r).await.map(|m| m.at), Some(wall(1)));

    set_obs(&r, Some(streamer(true))).await;
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE * 2, wall(2))
        .await;
    assert_eq!(mark(&r).await, None);
    for n in 3..6 {
        r.watch
            .tick_at(&mut tracker, t0 + SETTLE * n, wall(n))
            .await;
    }
    let told = [&end, &null, &null].map(Clone::clone).to_vec();
    assert_eq!(told_server(&r).await, told, "until the server takes it");

    // Ended once more, with no new chunk in between.
    set_obs(&r, Some(streamer(false))).await;
    let told = r
        .watch
        .tick_at(&mut tracker, t0 + SETTLE * 6, wall(6))
        .await;
    assert_eq!(told, Some(3));
    assert_eq!(mark(&r).await.map(|m| m.at), Some(wall(6)));

    // Asked for again while restreamer was away: the row still says the end.
    set_obs(&r, Some(streamer(true))).await;
    let mut tracker = Tracker::default();
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE * 7, wall(7))
        .await;
    assert_eq!(mark(&r).await, None);
    let told = [&end, &null, &null, &end, &null].map(Clone::clone).to_vec();
    assert_eq!(told_server(&r).await, told);
}

/// Everything the server was told about the end, in order.
async fn told_server(r: &Rig) -> Vec<serde_json::Value> {
    let requests = r.mock.received_requests().await.unwrap();
    let ends = requests.iter().filter(|q| q.url.path() == "/api/source");
    ends.map(|q| q.body_json().unwrap()).collect()
}

/// A publisher seen since the watch started: a later drop with OBS idle is
/// an outage of that publisher (CI's ffmpeg), never adopted.
#[tokio::test]
async fn no_adoption_after_a_publisher_was_seen() {
    let r = rig(0).await;
    set_delivering_status(&r).await;
    set_obs(&r, Some(obs_output("OBS_WEBSOCKET_OUTPUT_STOPPED"))).await;
    let t0 = Instant::now();
    let mut tracker = Tracker::default();
    r.watch.inpoint.set_connected(true);
    r.watch.tick_at(&mut tracker, t0, Utc::now()).await;
    r.watch.inpoint.set_connected(false);
    r.watch.tick_at(&mut tracker, t0 + SETTLE, Utc::now()).await;
    r.watch
        .tick_at(&mut tracker, t0 + SETTLE * 2, Utc::now())
        .await;
    assert_eq!(mark(&r).await, None);
    r.mock.verify().await;
}

/// The auto-stop meets another stop of the instance in flight, which then
/// fails before it marked the row: the window is kept, and the next tick
/// stops the delivery.
#[tokio::test]
async fn already_stopping_keeps_the_window_and_a_failed_other_stop_is_retried() {
    let r = rig(1).await;
    set_mark(&r, minutes(31)).await;
    set_obs(&r, None).await;
    let orch = orch_of(&r);
    let other = orch.stops().claim(r.instance_id).expect("claim");

    let t0 = Instant::now();
    let mut tracker = Tracker::default();
    r.watch.tick_at(&mut tracker, t0, Utc::now()).await;
    r.watch
        .tick_at(&mut tracker, t0 + past_grace(), Utc::now())
        .await;
    assert_ne!(instance_status(&r).await, "deleted");

    drop(other);
    r.watch
        .tick_at(&mut tracker, t0 + past_grace() + SETTLE, Utc::now())
        .await;
    assert_eq!(instance_status(&r).await, "deleted");
    assert!(!delivering(&r).await);
    r.mock.verify().await;
}

/// An end on the row older than a publisher this watch saw is stale (its
/// clear was never due: the event did not deliver at the connect). It is
/// cleared, never counted: the delivery is not stopped.
#[tokio::test]
async fn an_end_older_than_a_seen_publisher_is_cleared_not_counted() {
    let r = rig(0).await;
    set_mark(&r, minutes(31)).await;
    set_obs(&r, None).await;
    db::set_delivering_activated(&r.watch.pool, r.event_id, false)
        .await
        .unwrap();
    let t0 = Instant::now();
    let mut tracker = Tracker::default();
    r.watch.inpoint.set_connected(true);
    r.watch.tick_at(&mut tracker, t0, Utc::now()).await;
    assert!(
        mark(&r).await.is_some(),
        "precondition: nothing to clear yet"
    );

    db::set_delivering_activated(&r.watch.pool, r.event_id, true)
        .await
        .unwrap();
    r.watch.inpoint.set_connected(false);
    r.watch
        .tick_at(&mut tracker, t0 + past_grace(), Utc::now())
        .await;
    assert_eq!(mark(&r).await, None);
    assert!(delivering(&r).await);
    assert_ne!(instance_status(&r).await, "deleted");
    r.mock.verify().await;
}

/// A `failed` instance the failed reaper handed over: stopped by the watch
/// after the grace (trigger `failed_reaper`).
#[tokio::test]
async fn a_failed_reaper_hand_off_is_stopped_after_the_grace() {
    let mut r = rig(1).await;
    db::update_delivery_instance_status(&r.watch.pool, r.instance_id, "failed")
        .await
        .unwrap();
    set_mark(&r, minutes(3 * 60)).await;
    set_obs(&r, None).await;
    let mut tracker = Tracker::default();
    // The watch's own window stop would name the trigger `watch`.
    let t0 = Instant::now();
    r.watch.tick_at(&mut tracker, t0, Utc::now()).await;
    orch_of(&r).hand_off_source_end(
        r.event_id,
        r.instance_id,
        crate::source_end_auto_stop::HandoffKind::FailedReaper,
    );

    r.watch
        .tick_at(&mut tracker, Instant::now(), Utc::now())
        .await;
    assert_eq!(
        instance_status(&r).await,
        "failed",
        "stopped inside the grace"
    );

    r.watch
        .tick_at(&mut tracker, Instant::now() + past_grace(), Utc::now())
        .await;
    assert_eq!(instance_status(&r).await, "deleted");
    let rows = drain(&mut r.audit_rx);
    let auto = rows
        .iter()
        .find(|row| row.action == Action::DeliveryAutoStoppedAfterSourceEnd)
        .unwrap_or_else(|| panic!("no auto-stop row: {rows:?}"));
    assert_eq!(auto.detail["trigger"], "failed_reaper");
    assert!(!orch_of(&r).source_end_handoffs().contains(r.instance_id));
    r.mock.verify().await;
}

/// A publisher back inside the grace of a failed-reaper hand-off: the
/// instance is re-armed (`failed -> delivering`, health monitor) and kept.
#[tokio::test]
async fn a_failed_reaper_hand_off_with_a_publisher_back_is_rearmed() {
    let r = rig(0).await;
    db::update_delivery_instance_status(&r.watch.pool, r.instance_id, "failed")
        .await
        .unwrap();
    set_mark(&r, minutes(3 * 60)).await;
    set_obs(&r, None).await;
    orch_of(&r).hand_off_source_end(
        r.event_id,
        r.instance_id,
        crate::source_end_auto_stop::HandoffKind::FailedReaper,
    );
    let mut tracker = Tracker::default();
    r.watch.inpoint.set_connected(true);
    r.watch
        .tick_at(&mut tracker, Instant::now(), Utc::now())
        .await;

    assert_eq!(instance_status(&r).await, "delivering");
    assert!(take_rearmed(&r).await, "no health monitor restarted");
    assert!(!orch_of(&r).source_end_handoffs().contains(r.instance_id));
    assert_eq!(mark(&r).await, None);
    r.mock.verify().await;
}
