use super::*;

fn chunk(dir: &Path, name: &str) -> PathBuf {
    let file = dir.join(name);
    std::fs::write(&file, name).unwrap();
    file
}

#[tokio::test]
async fn a_chunk_reads_the_same_before_and_after_its_upload() {
    let dir = tempfile::tempdir().unwrap();
    let file = chunk(dir.path(), "chunk_1_000001.bin");
    assert_eq!(read(&file).await.unwrap(), b"chunk_1_000001.bin");

    keep(&file, SystemTime::now()).await;
    assert!(!file.exists(), "it no longer waits for its upload");
    assert_eq!(read(&file).await.unwrap(), b"chunk_1_000001.bin");
}

#[tokio::test]
async fn a_chunk_that_was_never_here_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let err = read(&dir.path().join("no.bin")).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
}

/// A disk that cannot be read is told as such, not as a chunk that is gone.
#[tokio::test]
async fn another_error_of_the_disk_is_not_hidden() {
    let dir = tempfile::tempdir().unwrap();
    // A folder cannot be read like a file, and a file is no folder.
    let err = read(dir.path()).await.unwrap_err();
    assert_ne!(err.kind(), io::ErrorKind::NotFound);
    std::fs::write(dir.path().join(DIR), "").unwrap();
    assert!(sweep(dir.path(), SystemTime::now()).await.is_err());
}

#[tokio::test]
async fn the_sweep_deletes_only_what_was_uploaded_long_enough_ago() {
    let dir = tempfile::tempdir().unwrap();
    let now = SystemTime::now();
    let old = chunk(dir.path(), "old.bin");
    let young = chunk(dir.path(), "young.bin");
    let waiting = chunk(dir.path(), "waiting.bin");
    // Written long ago, not uploaded: the only copy there is.
    std::fs::File::options()
        .write(true)
        .open(&waiting)
        .unwrap()
        .set_modified(now - KEEP * 10)
        .unwrap();
    keep(&old, now - KEEP).await;
    keep(&young, now - KEEP + Duration::from_secs(1)).await;

    assert_eq!(sweep(dir.path(), now).await.unwrap(), 1);
    assert!(read(&old).await.is_err());
    assert!(read(&young).await.is_ok());
    assert!(read(&waiting).await.is_ok());
}

#[tokio::test]
async fn the_time_counts_from_the_upload_not_from_the_writing() {
    let dir = tempfile::tempdir().unwrap();
    let now = SystemTime::now();
    let file = chunk(dir.path(), "late.bin");
    // An outage of the line: written an hour ago, uploaded only now.
    std::fs::File::options()
        .write(true)
        .open(&file)
        .unwrap()
        .set_modified(now - Duration::from_secs(3600))
        .unwrap();
    keep(&file, now).await;
    assert_eq!(sweep(dir.path(), now).await.unwrap(), 0);
    assert!(read(&file).await.is_ok());
}

#[tokio::test]
async fn a_folder_without_uploaded_chunks_is_no_error() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(sweep(dir.path(), SystemTime::now()).await.unwrap(), 0);
}

#[tokio::test]
async fn a_chunk_that_cannot_be_kept_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let file = chunk(dir.path(), "chunk.bin");
    // A file where the folder should be.
    std::fs::write(dir.path().join(DIR), "").unwrap();
    keep(&file, SystemTime::now()).await;
    assert!(!file.exists());
}

/// What a run before left behind is swept as soon as the program runs again.
#[tokio::test]
async fn a_restart_leaves_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let file = chunk(dir.path(), "before.bin");
    keep(&file, SystemTime::now() - KEEP * 2).await;

    let (stop, shutdown) = broadcast::channel(1);
    let run = tokio::spawn(run_sweep(dir.path().to_path_buf(), shutdown));
    let gone = tokio::time::timeout(Duration::from_secs(10), async {
        while read(&file).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(gone.is_ok(), "the old chunk is still there");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("the sweep ends with the program")
        .unwrap();
}
