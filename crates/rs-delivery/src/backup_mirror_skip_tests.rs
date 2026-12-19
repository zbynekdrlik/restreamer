//! #467: the backup maps every offered chunk in order, like the primary, so
//! a later shared rebase starts from the same base on both ingests. A chunk
//! its full queue dropped is mapped from its timeline skeleton; a failed
//! push maps the rest of its chunk. The wire proof is rs-rtmp-push's
//! `tests/skip_mapping_loopback.rs`.

use super::*;

/// A valid one-tag FLV chunk: a video tag at `ts` with a body that is
/// longer than a skeleton keeps, so a skeleton differs from the chunk.
fn flv_chunk(ts: u32) -> Vec<u8> {
    let body = [0x27, 0x01, 0, 0, 0, 0xAB, 0xCD, 0xEF];
    let mut out = vec![b'F', b'L', b'V', 1, 0x05, 0, 0, 0, 9, 0, 0, 0, 0];
    out.extend_from_slice(&[0x09, 0, 0, body.len() as u8]);
    out.extend_from_slice(&ts.to_be_bytes()[1..]);
    out.extend_from_slice(&[0, 0, 0, 0]);
    out.extend_from_slice(&body);
    out.extend_from_slice(&(11 + body.len() as u32).to_be_bytes());
    out
}

fn queued(chunk_id: i64, data: Vec<u8>, skipped: bool) -> Queued {
    Queued {
        chunk_id: Some(chunk_id),
        data: Arc::from(data),
        skipped,
    }
}

/// `(chunk_id, data, skipped)` of every entry, for exact comparison.
fn entries_of(entries: &VecDeque<Queued>) -> Vec<(Option<i64>, Vec<u8>, bool)> {
    entries
        .iter()
        .map(|e| (e.chunk_id, e.data.to_vec(), e.skipped))
        .collect()
}

#[test]
fn a_full_queue_turns_its_chunks_into_skeletons_in_place() {
    let skeleton = |ts| rs_rtmp_push::timeline_skeleton(&flv_chunk(ts));
    assert_ne!(skeleton(0), flv_chunk(0), "a skeleton drops the payload");

    // One skeleton from an earlier drop, then a full bound of chunks.
    let mut entries = VecDeque::from([queued(1, skeleton(0), true)]);
    for id in 2..2 + BACKUP_QUEUE_CHUNKS as i64 {
        entries.push_back(queued(id, flv_chunk(id as u32 * 2000), false));
    }
    assert_eq!(skip_stale_when_full(&mut entries), BACKUP_QUEUE_CHUNKS);
    let mut want = vec![(Some(1), skeleton(0), true)];
    for id in 2..2 + BACKUP_QUEUE_CHUNKS as i64 {
        want.push((Some(id), skeleton(id as u32 * 2000), true));
    }
    assert_eq!(
        entries_of(&entries),
        want,
        "every full chunk became its skeleton, in place and in order"
    );
}

#[test]
fn skeletons_never_count_against_the_queue_bound() {
    let mut entries: VecDeque<Queued> = (0..BACKUP_QUEUE_CHUNKS as i64)
        .map(|id| queued(id, vec![b'F', b'L', b'V'], true))
        .collect();
    for id in 10..10 + BACKUP_QUEUE_CHUNKS as i64 - 1 {
        entries.push_back(queued(id, flv_chunk(0), false));
    }
    let before = entries_of(&entries);
    assert_eq!(
        skip_stale_when_full(&mut entries),
        0,
        "one full chunk short of the bound: nothing is stale"
    );
    assert_eq!(entries_of(&entries), before, "and nothing changes");
}

#[tokio::test(start_paused = true)]
async fn the_backup_maps_each_dropped_chunk_from_its_skeleton_in_order() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let backup = Mock {
        gate: Some(Arc::clone(&gate)),
        ..Mock::default()
    };
    let backup_log = Arc::clone(&backup.log);
    let mut tee = tee_with(Mock::default(), backup, None);

    let newest = 2 + BACKUP_QUEUE_CHUNKS as u32;
    for id in 1..=newest {
        Pushable::label_chunk(&mut tee, i64::from(id));
        tee.push_flv_bytes(&flv_chunk(id * 2000))
            .await
            .expect("primary push");
        if id == 1 {
            settle(100, || pushes(&backup_log).len() == 1).await;
        }
    }
    gate.add_permits(2);
    settle(100, || pushes(&backup_log).len() == 2).await;

    let mut want = vec![Event::Push(flv_chunk(2000))];
    for id in 2..newest {
        want.push(Event::Skip(rs_rtmp_push::timeline_skeleton(&flv_chunk(
            id * 2000,
        ))));
    }
    want.push(Event::Push(flv_chunk(newest * 2000)));
    assert_eq!(
        *backup_log.lock().unwrap(),
        want,
        "chunks 2-5 are mapped (their skeletons, in order) but not sent, on the \
         unchanged mapping, and chunk 6 goes out after them"
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_backup_push_maps_the_rest_of_its_chunk_before_the_close() {
    let backup = Mock {
        results: VecDeque::from([Err(remote_closed())]),
        ..Mock::default()
    };
    let backup_log = Arc::clone(&backup.log);
    let mut tee = tee_with(Mock::default(), backup, None);

    tee.push_flv_bytes(&chunk(1)).await.expect("primary push");
    settle(100, || backup_log.lock().unwrap().contains(&Event::Close)).await;
    assert_eq!(
        *backup_log.lock().unwrap(),
        vec![
            Event::Push(chunk(1)),
            Event::SkipUnsent(chunk(1)),
            Event::Close
        ],
        "the backup's mapping takes the part of chunk 1 its push did not get \
         out, as the primary sent it all"
    );
}

#[tokio::test(start_paused = true)]
async fn the_tee_maps_the_unsent_rest_on_the_primary_only() {
    let primary = Mock::default();
    let primary_log = Arc::clone(&primary.log);
    let backup = Mock::default();
    let backup_log = Arc::clone(&backup.log);
    let mut tee = tee_with(primary, backup, None);

    tee.push_flv_bytes(&chunk(1)).await.expect("primary push");
    settle(100, || pushes(&backup_log).len() == 1).await;
    Pushable::skip_unsent(&mut tee, &chunk(1));
    settle(100, || false).await;
    assert_eq!(
        *primary_log.lock().unwrap(),
        vec![Event::Push(chunk(1)), Event::SkipUnsent(chunk(1))]
    );
    assert_eq!(
        *backup_log.lock().unwrap(),
        vec![Event::Push(chunk(1))],
        "the backup sent the chunk: nothing of it is unsent there"
    );
}
