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
    // Bind, read the port, close: the connect is then refused. Linux refuses
    // at once; Windows retries a refused SYN and reports it after ~2 s
    // (windows-latest, dev run 50179886769). The connect bound is therefore
    // 10 s: under it the refusal arrives as a connect failure on both, while
    // a 1 s bound turned the Windows refusal into a plain timeout.
    let addr = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let fetcher = S3Fetcher::new_with_timeout(
        &config_for(format!("http://{addr}")),
        "evt",
        Duration::from_secs(10),
    )
    .unwrap();

    let msg = fetch_error(&fetcher).await;

    assert!(
        msg.contains("[peer none: connect failed; dns 127.0.0.1 ipv4]"),
        "a failed connect must say there was no peer and list the DNS answer: {msg}"
    );
}

#[test]
fn peer_notes_name_the_address_and_family() {
    let v4: SocketAddr = "88.198.120.64:443".parse().unwrap();
    let v6: SocketAddr = "[2a01:4f8:b001::1]:443".parse().unwrap();
    assert_eq!(peer_note(Some(v4)), " [peer 88.198.120.64:443 ipv4]");
    assert_eq!(peer_note(Some(v6)), " [peer [2a01:4f8:b001::1]:443 ipv6]");
    assert_eq!(peer_note(None), " [peer unknown]");

    assert_eq!(
        no_peer_note(true, Ok(vec![v4, v6])),
        " [peer none: connect failed; dns 88.198.120.64 ipv4, 2a01:4f8:b001::1 ipv6]"
    );
    assert_eq!(
        no_peer_note(false, Ok(vec![])),
        " [peer unknown: no response; dns no addresses]",
        "a send or header timeout may have had a connection"
    );
    assert_eq!(
        no_peer_note(true, Err("nxdomain".into())),
        " [peer none: connect failed; dns error: nxdomain]"
    );
}

#[test]
fn endpoint_host_reads_host_and_port() {
    assert_eq!(
        endpoint_host("https://fsn1.your-objectstorage.com"),
        Some(("fsn1.your-objectstorage.com".to_string(), 443))
    );
    assert_eq!(
        endpoint_host("http://127.0.0.1:9000"),
        Some(("127.0.0.1".to_string(), 9000))
    );
    assert_eq!(
        endpoint_host("http://[::1]:9000"),
        Some(("::1".to_string(), 9000))
    );
    assert_eq!(endpoint_host("not a url"), None);
}

#[test]
fn unique_addrs_keeps_the_first_of_each_in_order() {
    let a: SocketAddr = "10.0.0.1:443".parse().unwrap();
    let b: SocketAddr = "[2a01::1]:443".parse().unwrap();
    assert_eq!(unique_addrs([a, b, a, b]), vec![a, b]);
}

#[test]
fn a_dns_note_is_reused_until_its_ttl() {
    assert!(dns_note_is_fresh(Duration::ZERO));
    assert!(dns_note_is_fresh(DNS_NOTE_TTL - Duration::from_millis(1)));
    assert!(!dns_note_is_fresh(DNS_NOTE_TTL), "at the TTL it is stale");
}

/// Review of #459: the lookup runs while the failed fetch holds its GET
/// permit, so an answer younger than the TTL is reused; an older one is
/// looked up again.
#[tokio::test]
async fn the_dns_answer_is_cached_for_the_notes() {
    let fetcher = S3Fetcher::new_with_timeout(
        &config_for("http://127.0.0.1:9".to_string()),
        "evt",
        Duration::from_secs(1),
    )
    .unwrap();
    let local: SocketAddr = "127.0.0.1:9".parse().unwrap();

    assert_eq!(fetcher.resolve_endpoint().await, Ok(vec![local]));

    *fetcher.dns_note.lock().unwrap() =
        Some((std::time::Instant::now(), Err("cached".to_string())));
    assert_eq!(
        fetcher.resolve_endpoint().await,
        Err("cached".to_string()),
        "a fresh answer is reused"
    );

    let old = std::time::Instant::now()
        .checked_sub(DNS_NOTE_TTL + Duration::from_secs(1))
        .expect("the clock is past the TTL");
    *fetcher.dns_note.lock().unwrap() = Some((old, Err("stale".to_string())));
    assert_eq!(
        fetcher.resolve_endpoint().await,
        Ok(vec![local]),
        "a stale answer is looked up again"
    );
}
