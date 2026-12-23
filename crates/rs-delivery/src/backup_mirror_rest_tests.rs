//! #476: an ingest that died stays away while its twin carries the program.
//!
//! camera-box's release test of 23.12.2026: each planned ingest death made
//! the finished YouTube video jump forward by exactly the part of the chunk
//! the dead session did not send (54 and 11 pictures), and back a few seconds
//! later. YouTube takes a session that is back within seconds for the same
//! stream and joins it to the old one, hole and all. Measured the same day on
//! numbered test broadcasts: an ingest that stayed away for a minute cost no
//! picture and repeated none.

use super::*;

/// Longer than the rest of an ingest, whatever is left of it.
const PAST_THE_REST: Duration = Duration::from_secs(61);

/// A tee whose twins both delivered chunk 1.
async fn twins_on_air(
    primary_results: Vec<Result<(), PushError>>,
    backup_results: Vec<Result<(), PushError>>,
    timeline_end: Option<Instant>,
) -> (TeePusher<Mock>, Log, Log) {
    let primary = Mock {
        results: primary_results.into(),
        timeline_end,
        ..Mock::default()
    };
    let backup = Mock {
        results: backup_results.into(),
        ..Mock::default()
    };
    let (primary_log, backup_log) = (Arc::clone(&primary.log), Arc::clone(&backup.log));
    let mut tee = tee_with(primary, backup, None);
    push(&mut tee, 1).await.expect("primary push");
    (tee, primary_log, backup_log)
}

/// Push chunk `i` and let the backup work it off.
async fn push(tee: &mut TeePusher<Mock>, i: u8) -> Result<(), PushError> {
    Pushable::label_chunk(tee, i64::from(i));
    let result = tee.push_flv_bytes(&chunk(i)).await;
    settle(100, || false).await;
    result
}

/// Push chunk `i`, which kills the primary, as the consumer does it: every
/// failed push is followed by a `close`.
async fn push_and_die(tee: &mut TeePusher<Mock>, i: u8) {
    push(tee, i).await.expect_err("the primary dies");
    Pushable::close(tee).await;
}

#[tokio::test(start_paused = true)]
async fn a_dead_primary_stays_away_while_the_backup_carries() {
    let (mut tee, primary_log, backup_log) =
        twins_on_air(vec![Ok(()), Err(remote_closed())], vec![], None).await;
    push_and_die(&mut tee, 2).await;

    tokio::time::advance(Duration::from_secs(50)).await;
    push(&mut tee, 3).await.expect("the backup carries chunk 3");
    assert_eq!(
        *primary_log.lock().unwrap(),
        vec![
            Event::Push(chunk(1)),
            Event::Push(chunk(2)),
            Event::Close,
            Event::Skip(chunk(3))
        ],
        "chunk 3 only moves the primary's mapping: no new session yet"
    );

    tokio::time::advance(PAST_THE_REST).await;
    push(&mut tee, 4).await.expect("primary push");
    assert_eq!(pushes(&primary_log), vec![chunk(1), chunk(2), chunk(4)]);
    assert_eq!(
        pushes(&backup_log),
        vec![chunk(1), chunk(2), chunk(3), chunk(4)],
        "the backup carried every chunk"
    );
}

#[tokio::test(start_paused = true)]
async fn a_dead_backup_stays_away_while_the_primary_carries() {
    let (mut tee, primary_log, backup_log) =
        twins_on_air(vec![], vec![Ok(()), Err(remote_closed())], None).await;
    push(&mut tee, 2).await.expect("primary push");

    // Past the backup's own reconnect floor, inside the rest.
    tokio::time::sleep(Duration::from_secs(50)).await;
    push(&mut tee, 3).await.expect("primary push");
    assert_eq!(
        *backup_log.lock().unwrap(),
        vec![
            Event::Push(chunk(1)),
            Event::Push(chunk(2)),
            Event::SkipUnsent(chunk(2)),
            Event::Close,
            Event::Skip(chunk(3))
        ],
        "chunk 3 only moves the backup's mapping"
    );

    tokio::time::sleep(PAST_THE_REST).await;
    push(&mut tee, 4).await.expect("primary push");
    assert_eq!(pushes(&backup_log), vec![chunk(1), chunk(2), chunk(4)]);
    assert_eq!(
        pushes(&primary_log),
        vec![chunk(1), chunk(2), chunk(3), chunk(4)]
    );
}

/// With the twin gone too, a gap beats darkness: nobody waits.
#[tokio::test(start_paused = true)]
async fn a_resting_primary_is_back_at_once_when_the_backup_dies() {
    let (mut tee, primary_log, backup_log) = twins_on_air(
        vec![Ok(()), Err(remote_closed())],
        vec![Ok(()), Ok(()), Err(remote_closed())],
        None,
    )
    .await;
    push_and_die(&mut tee, 2).await;
    push(&mut tee, 3).await.expect("the primary rests");
    assert_eq!(pushes(&primary_log), vec![chunk(1), chunk(2)]);

    // The backup died on chunk 3, and its own reconnect floor (3 s) passed.
    tokio::time::sleep(Duration::from_secs(4)).await;
    push(&mut tee, 4).await.expect("primary push");
    assert_eq!(
        pushes(&primary_log),
        vec![chunk(1), chunk(2), chunk(4)],
        "the primary does not wait out its rest"
    );
    assert_eq!(
        pushes(&backup_log),
        vec![chunk(1), chunk(2), chunk(3), chunk(4)],
        "and the backup, which died while the primary was away, takes no rest"
    );
}

/// The consumer runs at the pace of the primary's pushes, so a chunk the
/// primary only maps must still take its time.
#[tokio::test(start_paused = true)]
async fn a_resting_primary_keeps_the_pace_of_the_program() {
    let end = Instant::now() + Duration::from_secs(7);
    let (mut tee, _primary_log, _backup_log) =
        twins_on_air(vec![Ok(()), Err(remote_closed())], vec![], Some(end)).await;
    push_and_die(&mut tee, 2).await;

    push(&mut tee, 3).await.expect("the primary rests");
    assert!(
        Instant::now() >= end,
        "chunk 3 ends when its last tag is due on the twins' clock"
    );
}

/// An ingest that never delivered has nothing YouTube could join: it keeps
/// trying (go-live).
#[tokio::test(start_paused = true)]
async fn an_ingest_that_was_never_on_air_does_not_rest() {
    let primary = Mock {
        results: VecDeque::from([Err(remote_closed())]),
        ..Mock::default()
    };
    let backup = Mock {
        results: VecDeque::from([Err(remote_closed())]),
        ..Mock::default()
    };
    let (primary_log, backup_log) = (Arc::clone(&primary.log), Arc::clone(&backup.log));
    let mut tee = tee_with(primary, backup, None);
    push(&mut tee, 1)
        .await
        .expect_err("a refused first connect");
    tokio::time::sleep(Duration::from_secs(4)).await;
    push(&mut tee, 2).await.expect("primary push");
    assert_eq!(pushes(&primary_log), vec![chunk(1), chunk(2)]);
    assert_eq!(pushes(&backup_log), vec![chunk(1), chunk(2)]);
}

/// Without a twin the reconnect stays immediate.
#[tokio::test(start_paused = true)]
async fn a_primary_without_a_backup_never_rests() {
    let primary = Mock {
        results: VecDeque::from([Ok(()), Err(remote_closed())]),
        ..Mock::default()
    };
    let log = Arc::clone(&primary.log);
    let mut tee = TeePusher::new(primary, None);
    push(&mut tee, 1).await.expect("push");
    push_and_die(&mut tee, 2).await;
    push(&mut tee, 3).await.expect("push");
    assert_eq!(pushes(&log), vec![chunk(1), chunk(2), chunk(3)]);
}

/// A backup that hangs still counts as connected. The primary must notice
/// that it no longer delivers.
#[tokio::test(start_paused = true)]
async fn a_resting_primary_comes_back_when_the_backup_hangs() {
    let gate = Arc::new(tokio::sync::Semaphore::new(2));
    let primary = Mock {
        results: VecDeque::from([Ok(()), Err(remote_closed())]),
        ..Mock::default()
    };
    let backup = Mock {
        gate: Some(gate),
        ..Mock::default()
    };
    let primary_log = Arc::clone(&primary.log);
    let mut tee = tee_with(primary, backup, None);
    push(&mut tee, 1).await.expect("primary push");
    push_and_die(&mut tee, 2).await;
    // The backup delivered 1 and 2 and hangs in 3.
    for i in 3..=5 {
        push(&mut tee, i).await.expect("push");
    }
    assert_eq!(
        pushes(&primary_log),
        vec![chunk(1), chunk(2), chunk(5)],
        "two chunks behind: the backup delivers nothing any more"
    );
}

/// The consumer drops a push that runs into its write timeout, so no result
/// reaches the tee: the `close` after it starts the rest.
#[tokio::test(start_paused = true)]
async fn a_primary_cut_off_at_the_write_timeout_rests_too() {
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let primary = Mock {
        gate: Some(Arc::clone(&gate)),
        ..Mock::default()
    };
    let primary_log = Arc::clone(&primary.log);
    let mut tee = tee_with(primary, Mock::default(), None);
    push(&mut tee, 1).await.expect("primary push");
    tokio::time::timeout(Duration::from_secs(30), push(&mut tee, 2))
        .await
        .expect_err("the push hangs");
    Pushable::close(&mut tee).await;
    gate.add_permits(5);

    push(&mut tee, 3).await.expect("the backup carries chunk 3");
    assert_eq!(pushes(&primary_log), vec![chunk(1), chunk(2)]);
}

/// A re-send means the backup did not carry the chunk: the primary is back
/// for good, not for one chunk.
#[tokio::test(start_paused = true)]
async fn a_re_send_ends_the_rest() {
    let (mut tee, primary_log, _backup_log) =
        twins_on_air(vec![Ok(()), Err(remote_closed())], vec![], None).await;
    push_and_die(&mut tee, 2).await;
    tee.repush_flv_bytes(&chunk(2)).await.expect("re-send");
    push(&mut tee, 3).await.expect("primary push");
    assert_eq!(
        pushes(&primary_log),
        vec![chunk(1), chunk(2), chunk(2), chunk(3)]
    );
}
