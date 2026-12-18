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

    let (plain, plain_backup) = endpoint_pushers(&target(ServiceType::YtRtmp, true), None);
    assert!(plain.fault_hook().is_none(), "no CI event: no hook");
    assert!(plain_backup.expect("backup").fault_hook().is_none());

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
