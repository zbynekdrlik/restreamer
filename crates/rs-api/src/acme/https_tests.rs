//! Tests of the HTTPS listener (#448): it serves the loaded certificate
//! (test-CA fixture) and the app behind it, and swaps a renewed one in.

use std::time::Duration;

use super::*;
use crate::acme::test_certs::{TestCa, handshake, https_get};

const NAME: &str = "box.example.org";

fn app() -> Router {
    Router::new().route("/hello", axum::routing::get(|| async { "hello over tls" }))
}

#[tokio::test]
async fn the_listener_serves_the_loaded_certificate_and_the_app() {
    let ca = TestCa::new();
    let https = Https::bind("127.0.0.1:0".parse().unwrap(), app()).unwrap();
    // Bound but without a certificate: nothing is served yet.
    assert!(!https.serving());
    let pem = ca.pem(NAME, 60);
    https.set_cert(&pem).unwrap();
    assert!(https.serving());
    let served = handshake(https.addr(), NAME, &ca.pem).await.unwrap();
    assert_eq!(served, pem.info);
    let (status, body) = https_get(https.addr(), NAME, &ca.pem, "/hello")
        .await
        .unwrap();
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert!(body.contains("hello over tls"), "{body}");
    // A client without SNI (an IP in the address bar) gets it too.
    let no_sni = crate::acme::test_certs::connect(https.addr(), NAME, &ca.pem, false).await;
    assert!(no_sni.is_ok(), "{:?}", no_sni.err());
    // A client that trusts another CA refuses it.
    assert!(
        handshake(https.addr(), NAME, &TestCa::new().pem)
            .await
            .is_err()
    );
    https.stop(Duration::from_millis(10));
    assert!(https.stopped(Duration::from_secs(5)).await);
}

#[tokio::test]
async fn a_renewed_certificate_is_swapped_in_and_a_bad_pair_changes_nothing() {
    let first = TestCa::new();
    let https = Https::bind("127.0.0.1:0".parse().unwrap(), app()).unwrap();
    https.set_cert(&first.pem(NAME, 10)).unwrap();
    let second = TestCa::new();
    let renewed = second.pem(NAME, 90);
    https.set_cert(&renewed).unwrap();
    let served = handshake(https.addr(), NAME, &second.pem).await.unwrap();
    assert_eq!(served.not_after, renewed.info.not_after);
    assert!(handshake(https.addr(), NAME, &first.pem).await.is_err());
    // A key that is not the certificate's is refused; the renewed one stays.
    let mut foreign = second.pem(NAME, 5);
    foreign.key = second.pem(NAME, 5).key;
    let error = https.set_cert(&foreign).unwrap_err();
    assert!(
        error.starts_with("the certificate and the key do not go together"),
        "{error}"
    );
    let still = handshake(https.addr(), NAME, &second.pem).await.unwrap();
    assert_eq!(still.not_after, renewed.info.not_after);
    https.stop(Duration::from_millis(10));
    assert!(https.stopped(Duration::from_secs(5)).await);
}

#[tokio::test]
async fn a_stopped_listener_frees_its_port_and_cannot_start() {
    let https = Https::bind("127.0.0.1:0".parse().unwrap(), app()).unwrap();
    let addr = https.addr();
    https.stop(Duration::from_millis(10));
    assert!(
        https.stopped(Duration::from_millis(10)).await,
        "never served"
    );
    // The socket is closed at once.
    drop(std::net::TcpListener::bind(addr).expect("the port is free again"));
    let error = https.set_cert(&TestCa::new().pem(NAME, 60)).unwrap_err();
    assert_eq!(error, "starting the HTTPS listener: it was stopped");
    assert!(!https.serving());
}

#[test]
fn a_taken_port_is_a_bind_error() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap();
    assert!(Https::bind(addr, app()).is_err());
}
