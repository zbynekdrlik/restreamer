//! An uploaded chunk stays on this computer for some minutes (#459).
//!
//! The storage can confirm an upload and then not give the chunk out for
//! minutes (31.12.2026: chunk 141, 2 min 14 s after its confirmed upload).
//! Until then this computer has the only copy the outputs can get, so the
//! uploader no longer deletes the file at once: it moves it to `sent/` beside
//! the waiting chunks, stamped with the time of the upload. The sweep reads
//! that folder, so a restart leaves nothing behind. A full disk is worse than
//! a missing second copy: while the volume is critically full, nothing stays.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use tokio::sync::broadcast;
use tracing::{debug, warn};

/// How long an uploaded chunk stays: longer than any output's buffer.
/// 5 min of a 19 Mbit/s stream are 0.7 GB.
pub const KEEP: Duration = Duration::from_secs(300);

/// The folder of the uploaded chunks, inside the chunk folder.
const DIR: &str = "sent";

/// How often the sweep looks: as often as the disk monitor.
const SWEEP_EVERY: Duration = Duration::from_secs(10);

/// Where the uploaded chunk that was written to `chunk_file` lies.
fn kept_path(chunk_file: &Path) -> PathBuf {
    let dir = chunk_file.with_file_name(DIR);
    match chunk_file.file_name() {
        Some(name) => dir.join(name),
        None => dir,
    }
}

/// Keep `chunk_file`, uploaded at `now`. A file that cannot be moved is
/// deleted: it must not fill the disk.
pub async fn keep(chunk_file: &Path, now: SystemTime) {
    if let Err(e) = move_away(chunk_file, now).await {
        warn!(
            "uploaded chunk {} cannot be kept, deleting it: {e}",
            chunk_file.display()
        );
        let _ = tokio::fs::remove_file(chunk_file).await;
    }
}

async fn move_away(chunk_file: &Path, now: SystemTime) -> io::Result<()> {
    let kept = kept_path(chunk_file);
    if let Some(dir) = kept.parent() {
        tokio::fs::create_dir_all(dir).await?;
    }
    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .open(chunk_file)
        .await?
        .into_std()
        .await;
    file.set_modified(now)?;
    // Windows does not move an open file.
    drop(file);
    tokio::fs::rename(chunk_file, kept).await
}

/// The bytes of the chunk written to `chunk_file`, uploaded or not.
pub async fn read(chunk_file: &Path) -> io::Result<Vec<u8>> {
    match tokio::fs::read(chunk_file).await {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            tokio::fs::read(kept_path(chunk_file)).await
        }
        read => read,
    }
}

/// How long a chunk stays on a disk that is critically full or not.
fn stay(disk_critical: bool) -> Duration {
    if disk_critical { Duration::ZERO } else { KEEP }
}

/// Delete the chunks uploaded `keep` before `now` or earlier. Returns how
/// many. One that cannot be deleted holds nothing else back.
pub async fn sweep(chunk_dir: &Path, now: SystemTime, keep: Duration) -> io::Result<usize> {
    let mut entries = match tokio::fs::read_dir(chunk_dir.join(DIR)).await {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        entries => entries?,
    };
    let mut deleted = 0;
    while let Some(entry) = entries.next_entry().await? {
        match delete_if_old(&entry, now, keep).await {
            Ok(old) => deleted += usize::from(old),
            Err(e) => warn!(
                "uploaded chunk {} cannot be deleted: {e}",
                entry.path().display()
            ),
        }
    }
    Ok(deleted)
}

async fn delete_if_old(
    entry: &tokio::fs::DirEntry,
    now: SystemTime,
    keep: Duration,
) -> io::Result<bool> {
    let uploaded_at = entry.metadata().await?.modified()?;
    let old = now.duration_since(uploaded_at).is_ok_and(|age| age >= keep);
    if old {
        tokio::fs::remove_file(entry.path()).await?;
    }
    Ok(old)
}

/// Sweep the uploaded chunks of `chunk_dir` until shutdown. `disk_critical`
/// is the disk monitor's flag for the same volume.
pub async fn run_sweep(
    chunk_dir: PathBuf,
    disk_critical: Arc<AtomicBool>,
    mut shutdown: broadcast::Receiver<()>,
) {
    let mut every = tokio::time::interval(SWEEP_EVERY);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = shutdown.recv() => return,
            _ = every.tick() => {}
        }
        let keep = stay(disk_critical.load(Ordering::Relaxed));
        match sweep(&chunk_dir, SystemTime::now(), keep).await {
            Ok(deleted) => debug!("{deleted} uploaded chunks deleted after {keep:?}"),
            Err(e) => warn!("the sweep of the uploaded chunks failed: {e}"),
        }
    }
}

#[cfg(test)]
#[path = "sent_files_tests.rs"]
mod tests;
