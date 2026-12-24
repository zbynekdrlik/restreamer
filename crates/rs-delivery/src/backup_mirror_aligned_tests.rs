//! #467: the two pushers of a YouTube endpoint (primary + backup ingest)
//! must keep mapping the same chunk to the same wire timestamps.
//!
//! SNV live 17.12.2026: YT-BB-RTMP's primary died 1.4 s into chunk 2834. The
//! consumer reconnected and re-sent the chunk on a NEW mapping that started
//! past the 1.4 s already sent, so from then on the primary put every chunk
//! 1.4 s later on the wire than the backup did. YouTube's archive of that
//! channel lost 65 s in ~11 s cuts over the next minutes; the two channels
//! whose primary never died were clean.
//!
//! So: both pushers of a mirrored endpoint keep their mapping across a
//! reconnect, and a chunk the in-step backup carries is not re-sent: the
//! primary resumes with the next chunk on its unchanged mapping.

use super::*;

#[test]
fn the_backup_carries_a_chunk_only_when_connected_and_in_step() {
    assert!(
        backup_carries(true, Some(41), 42),
        "in step: done with the chunk before, so it is on this one now"
    );
    assert!(
        backup_carries(true, Some(42), 42),
        "it already pushed this one"
    );
    assert!(backup_carries(true, Some(45), 42), "it is ahead of it");
    assert!(
        !backup_carries(true, Some(40), 42),
        "two chunks behind: a full queue may drop the chunk before its turn"
    );
    assert!(
        !backup_carries(false, Some(41), 42),
        "its last push failed: it is down"
    );
    assert!(!backup_carries(true, None, 42), "it pushed nothing yet");
}

#[tokio::test(start_paused = true)]
async fn the_tee_asks_its_backup_whether_it_carries_the_chunk() {
    let tee = tee_with(Mock::default(), Mock::default(), None);
    let state = tee.backup.as_ref().expect("backup").state();
    assert!(
        !tee.mirror_carries(42),
        "a backup that pushed nothing carries nothing"
    );

    state.note_pushed(0, Some(41));
    assert!(tee.mirror_carries(42), "the backup is on chunk 42");
    assert!(
        !tee.mirror_carries(43),
        "chunk 43 is two ahead of the backup's last push"
    );

    state.note_died("Broken pipe (os error 32)", 1);
    assert!(!tee.mirror_carries(42), "a dead backup carries nothing");
}

#[test]
fn a_plain_pusher_carries_nothing() {
    let pusher = RtmpPusher::new(
        "rtmp://127.0.0.1:1/live/x".to_string(),
        PusherConfig::default(),
    );
    assert!(!Pushable::mirror_carries(&pusher, 42));
}

#[test]
fn a_tee_without_a_backup_carries_nothing() {
    let tee = TeePusher::new(Mock::default(), None);
    assert!(!tee.mirror_carries(42));
}

/// Without a twin there is no timeline to keep in step: the unsent rest of a
/// failed push is not mapped (it would only move the wire ahead).
#[test]
fn a_tee_without_a_backup_maps_nothing_unsent() {
    let primary = Mock::default();
    let primary_log = Arc::clone(&primary.log);
    let mut tee = TeePusher::new(primary, None);

    tee.skip_unsent(&chunk(9));

    assert_eq!(*primary_log.lock().unwrap(), Vec::new());
}

/// A two-tag FLV chunk: inter-frame video tags at `from` and `from + 40`.
fn video_chunk(from: u32) -> Vec<u8> {
    let mut out = vec![b'F', b'L', b'V', 1, 0x05, 0, 0, 0, 9, 0, 0, 0, 0];
    for ts in [from, from + 40] {
        let body = [0x27, 0x01, 0, 0, 0, 0xAB];
        out.extend_from_slice(&[0x09, 0, 0, body.len() as u8]);
        out.extend_from_slice(&ts.to_be_bytes()[1..]);
        out.extend_from_slice(&[0, 0, 0, 0]);
        out.extend_from_slice(&body);
        out.extend_from_slice(&(11 + body.len() as u32).to_be_bytes());
    }
    out
}

/// The real pusher behind `Pushable`: a refused first connect maps the
/// chunk the backup carried (`skip_unsent`), and a dropped chunk the pusher
/// lags behind is mapped from its skeleton (`skip_flv_bytes`).
#[tokio::test]
async fn a_plain_pusher_maps_through_its_pushable_methods() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a probe port");
    let addr = listener.local_addr().expect("probe addr");
    drop(listener);
    let mut pusher = RtmpPusher::new(
        format!("rtmp://{addr}/live/x"),
        PusherConfig {
            keep_mapping_on_reconnect: true,
            ..PusherConfig::default()
        },
    );
    let first = video_chunk(0);
    assert!(Pushable::push_flv_bytes(&mut pusher, &first).await.is_err());

    Pushable::skip_unsent(&mut pusher, &first);
    assert_eq!(
        pusher.last_output_ts_ms(),
        41,
        "the refused first push opened the twin's timeline at base 1"
    );

    // The pusher's clock runs past the next chunk: it lags it.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    Pushable::skip_flv_bytes(
        &mut pusher,
        &rs_rtmp_push::timeline_skeleton(&video_chunk(80)),
    );
    assert_eq!(pusher.last_output_ts_ms(), 121, "the skeleton is mapped");
}

/// A re-send on a mirrored primary (the backup could not carry the chunk)
/// repeats tags the dead session already put on the wire, so it needs a new
/// mapping past them, as every reconnect had before #467: the reconnect
/// itself no longer starts one for a mirrored pusher.
#[tokio::test(start_paused = true)]
async fn a_mirrored_re_send_starts_a_new_mapping_before_it_pushes() {
    let primary = Mock::default();
    let primary_log = Arc::clone(&primary.log);
    let mut tee = tee_with(primary, Mock::default(), None);

    tee.repush_flv_bytes(&chunk(9)).await.expect("repush");

    assert_eq!(
        *primary_log.lock().unwrap(),
        vec![Event::NewMapping, Event::Push(chunk(9))],
        "the mapping must move past the dead session's tags before the re-send"
    );
}

/// Without a backup the pusher starts its new mapping on the reconnect
/// itself: the tee must not add a second one.
#[tokio::test(start_paused = true)]
async fn a_plain_re_send_leaves_the_mapping_to_the_reconnect() {
    let primary = Mock::default();
    let primary_log = Arc::clone(&primary.log);
    let mut tee = TeePusher::new(primary, None);

    tee.repush_flv_bytes(&chunk(9)).await.expect("repush");

    assert_eq!(*primary_log.lock().unwrap(), vec![Event::Push(chunk(9))]);
}

#[tokio::test]
async fn only_the_pushers_of_a_mirrored_endpoint_keep_their_mapping_across_a_reconnect() {
    let stats: Stats = Arc::new(tokio::sync::Mutex::new(
        crate::endpoint_stats::EndpointStats::default(),
    ));
    let yt = build_endpoint_pusher(&target(ServiceType::YtRtmp, true), &stats).await;
    assert!(
        yt.primary.keeps_mapping_on_reconnect(),
        "the YouTube primary has a backup twin: it keeps its mapping"
    );
    let fb = build_endpoint_pusher(&target(ServiceType::Facebook, true), &stats).await;
    assert!(
        !fb.primary.keeps_mapping_on_reconnect(),
        "Facebook has no twin: the old reconnect mapping stays"
    );
    let off = build_endpoint_pusher(&target(ServiceType::YtRtmp, false), &stats).await;
    assert!(
        !off.primary.keeps_mapping_on_reconnect(),
        "backup switched off: no twin"
    );

    assert!(
        pusher_config(true).keep_mapping_on_reconnect,
        "the backup pusher (and a mirrored primary) keep their mapping"
    );
    assert!(!pusher_config(false).keep_mapping_on_reconnect);
    assert_eq!(
        pusher_config(true).timeout_ms,
        PusherConfig::default().timeout_ms,
        "only the reconnect mapping differs"
    );
}

/// #469: the one factory installs an endpoint's fault hooks on BOTH pushers,
/// each on its own ingest's hook, and nothing on an endpoint without hooks.
#[test]
fn the_factory_hooks_each_ingest_of_a_ci_endpoint_and_nothing_else() {
    let faults = crate::ingest_fault::IngestFaults::default();
    let (primary, backup) = endpoint_pushers(&target(ServiceType::YtRtmp, true), Some(&faults));
    let backup = backup.expect("a YouTube target has a backup pusher");
    assert!(
        primary
            .fault_hook()
            .is_some_and(|h| h.same_hook(faults.hook(Ingest::Primary)))
    );
    assert!(
        backup
            .fault_hook()
            .is_some_and(|h| h.same_hook(faults.hook(Ingest::Backup)))
    );
    assert!(backup.keeps_mapping_on_reconnect());
    assert!(primary.keeps_mapping_on_reconnect());
    assert!(
        primary.shares_pacing_clock_with(&backup),
        "#467: the twins pace on one clock"
    );

    let (plain, plain_backup) = endpoint_pushers(&target(ServiceType::YtRtmp, true), None);
    let plain_backup = plain_backup.expect("backup");
    assert!(plain.fault_hook().is_none(), "no CI event: no hook");
    assert!(plain_backup.fault_hook().is_none());
    assert!(plain.shares_pacing_clock_with(&plain_backup));
    assert!(
        !plain.shares_pacing_clock_with(&primary),
        "each endpoint build has its own clock"
    );

    let (fb, fb_backup) = endpoint_pushers(&target(ServiceType::Facebook, true), Some(&faults));
    assert!(fb_backup.is_none(), "Facebook has no backup ingest");
    assert!(
        fb.fault_hook()
            .is_some_and(|h| h.same_hook(faults.hook(Ingest::Primary)))
    );
}

/// #469: `build_endpoint_pusher` takes the hooks from the endpoint stats, so
/// every pusher the endpoint builds (live, rescue, warmup) is severable.
#[tokio::test]
async fn the_built_pusher_uses_the_hooks_in_the_endpoint_stats() {
    let faults = Arc::new(crate::ingest_fault::IngestFaults::default());
    let stats: Stats = Arc::new(tokio::sync::Mutex::new(
        crate::endpoint_stats::EndpointStats {
            ingest_faults: Some(Arc::clone(&faults)),
            ..Default::default()
        },
    ));
    let hooked = build_endpoint_pusher(&target(ServiceType::YtRtmp, true), &stats).await;
    assert!(
        hooked
            .primary
            .fault_hook()
            .is_some_and(|h| h.same_hook(faults.hook(Ingest::Primary)))
    );

    let plain_stats: Stats = Arc::new(tokio::sync::Mutex::new(
        crate::endpoint_stats::EndpointStats::default(),
    ));
    let plain = build_endpoint_pusher(&target(ServiceType::YtRtmp, true), &plain_stats).await;
    assert!(plain.primary.fault_hook().is_none());
}

/// The mapped timeline's end reaches the re-pushing loops through
/// `Pushable` on the real pusher and through the tee.
#[tokio::test]
async fn the_timeline_end_reaches_the_loops_through_the_tee() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a probe port");
    let addr = listener.local_addr().expect("probe addr");
    drop(listener);
    let mut pusher = RtmpPusher::new(format!("rtmp://{addr}/live/x"), PusherConfig::default());
    assert_eq!(Pushable::timeline_end_at(&pusher), None, "no timeline yet");
    let first = video_chunk(0);
    assert!(pusher.push_flv_bytes(&first).await.is_err());
    pusher.skip_unsent(&first);
    let end = pusher.timeline_end_at();
    assert!(end.is_some(), "the refused push opened a timeline");
    assert_eq!(Pushable::timeline_end_at(&pusher), end);
    let tee = TeePusher::new(pusher, None);
    assert_eq!(Pushable::timeline_end_at(&tee), end);
}
