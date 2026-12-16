//! #459: every failed chunk GET names the address it talked to and its family
//! (IPv4 or IPv6), so a family that black-holes Hetzner object storage can be
//! pinned from the audit rows. A child module of `s3_fetch`.

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn config_for(endpoint: String) -> crate::api::S3Config {
    crate::api::S3Config {
        bucket: "b".to_string(),
        region: "us-east-1".to_string(),
        endpoint,
        access_key_id: "k".to_string(),
        secret_access_key: "s".to_string(),
    }
}

/// The fetch error text, failing the test on any other outcome.
async fn fetch_error(fetcher: &S3Fetcher) -> String {
    match tokio::time::timeout(Duration::from_secs(10), fetcher.fetch_chunk_with_meta(434))
        .await
        .expect("the fetch must end")
    {
        Err(S3FetchError::Fetch(m)) => m,
        Err(e) => panic!("expected a fetch error, got {e}"),
        Ok(_) => panic!("expected a fetch error, got a chunk or a 404"),
    }
}

/// A 503 from object storage (15.12., chunk 434) names the peer it came from.
#[tokio::test]
async fn a_status_error_names_the_peer_and_its_family() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _server = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let mut req = [0u8; 4096];
            let _ = sock.read(&mut req).await;
            let _ = sock
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    });
    let fetcher = S3Fetcher::new_with_timeout(
        &config_for(format!("http://{addr}")),
        "evt",
        Duration::from_secs(1),
    )
    .unwrap();

    let msg = fetch_error(&fetcher).await;

    assert!(msg.contains("status 503"), "the status stays first: {msg}");
    assert!(
        msg.contains(&format!("[peer {addr} ipv4]")),
        "the error must name the peer and its family: {msg}"
    );
    assert_eq!(
        crate::endpoint_audit::classify_s3_fetch_error(&msg),
        "503",
        "the peer note must not change the error class"
    );
}

/// A body cut after the headers names the peer too: the connection existed.
#[tokio::test]
async fn a_body_cut_names_the_peer() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((mut sock, _)) = listener.accept().await {
            let mut req = [0u8; 4096];
            let _ = sock.read(&mut req).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\n")
                .await;
            let _ = sock.write_all(&[7u8; 10_000]).await;
            held.push(sock); // never sends the rest
        }
    });
    let fetcher = S3Fetcher::new_with_timeout(
        &config_for(format!("http://{addr}")),
        "evt",
        Duration::from_secs(1),
    )
    .unwrap();

    let msg = fetch_error(&fetcher).await;

    assert!(
        msg.contains("timed out"),
        "the cut reads as a timeout: {msg}"
    );
    assert!(
        msg.contains(&format!("[peer {addr} ipv4]")),
        "the body cut must name the peer: {msg}"
    );
    assert_eq!(
        crate::endpoint_audit::classify_s3_fetch_error(&msg),
        "timeout"
    );
}

/// A connect that fails (11.12.: "error sending request: operation timed
/// out") has no peer. It says so, and lists what the endpoint resolves to.
#[tokio::test]
async fn a_failed_connect_says_no_peer_and_lists_the_resolved_addresses() {
    // Bind, read the port, close: the connect is then refused at once.
    let addr = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let fetcher = S3Fetcher::new_with_timeout(
        &config_for(format!("http://{addr}")),
        "evt",
        Duration::from_secs(1),
    )
    .unwrap();

    let msg = fetch_error(&fetcher).await;

    assert!(
        msg.contains("[peer none: connect failed; dns 127.0.0.1 ipv4]"),
        "a failed connect must say there was no peer and list the DNS answer: {msg}"
    );
}
