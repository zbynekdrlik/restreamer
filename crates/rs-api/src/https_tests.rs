//! Tests of the dashboard's HTTPS (#448, #480) as an update meets it: the
//! certificate of the version before is on disk, and the real listener of
//! `wstack-https` serves our router with it. Nothing here asks anybody for a
//! certificate.

use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use axum::extract::{ConnectInfo, Request};
use axum::middleware::{Next, from_fn};
use axum::routing::get;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, ServerName};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

use super::*;

const NAME: &str = "box.example.org";
const DAY: i64 = 86_400;

/// A CA, a certificate for NAME that it signed, and its key.
struct Issued {
    ca: String,
    chain: String,
    key: String,
    until: u64,
}

fn issued(days: i64) -> Issued {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let ca = params.self_signed(&key).unwrap().pem();
    let issuer = Issuer::new(params, key);

    let until = seconds() + days * DAY;
    let mut params = CertificateParams::new(vec![NAME.to_string()]).unwrap();
    params.not_after = time::OffsetDateTime::from_unix_timestamp(until).unwrap();
    let key = KeyPair::generate().unwrap();
    let chain = params.signed_by(&key, &issuer).unwrap().pem();
    Issued {
        ca,
        chain,
        key: key.serialize_pem(),
        until: u64::try_from(until).unwrap(),
    }
}

/// A config directory with the files of 0.29 in it.
fn before_the_update(issued: &Issued) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("acme");
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(folder.join("cert.pem"), &issued.chain).unwrap();
    std::fs::write(folder.join("key.pem"), &issued.key).unwrap();
    std::fs::write(folder.join("acme_account.json"), "{}").unwrap();
    dir
}

fn files(dir: &tempfile::TempDir) -> Vec<String> {
    let folder = std::fs::read_dir(dir.path().join("acme")).unwrap();
    let mut names: Vec<_> = folder
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// The feature on for NAME on a loopback port that nobody has.
fn api() -> ApiConfig {
    static LAST: AtomicU16 = AtomicU16::new(0);
    let https_port = loop {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = free.local_addr().unwrap().port();
        if LAST.swap(port, Ordering::SeqCst) != port {
            break port;
        }
    };
    ApiConfig {
        bind: "127.0.0.1".into(),
        https_port,
        acme: rs_core::config::AcmeConfig {
            enabled: true,
            hostname: Some(NAME.into()),
            ..Default::default()
        },
        ..Default::default()
    }
}

/// The status once it is as wanted.
async fn status(state: &HttpsState, wanted: impl Fn(&TlsStatus) -> bool) -> TlsStatus {
    let mut last = None;
    for _ in 0..1_000 {
        last = state.snapshot();
        if let Some(status) = last.clone().filter(&wanted) {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the status never came: {last:?}");
}

/// A connection for NAME that trusts only `ca`. The listener opens in a task,
/// so it may take a moment.
async fn connect(api: &ApiConfig, ca: &str) -> TlsStream<TcpStream> {
    let mut roots = rustls::RootCertStore::empty();
    let ca = CertificateDer::from_pem_slice(ca.as_bytes()).unwrap();
    roots.add(ca).unwrap();
    let ring = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(ring)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let name = ServerName::try_from(NAME).unwrap();
    let mut last = String::new();
    for _ in 0..1_000 {
        let connected = async {
            let tcp = TcpStream::connect(address(api)).await?;
            connector.connect(name.clone(), tcp).await
        };
        match connected.await {
            Ok(stream) => return stream,
            Err(e) => last = e.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no connection over TLS: {last}");
}

/// The status line and the body of a GET.
async fn ask(api: &ApiConfig, ca: &str, path: &str, header: &str) -> (String, String) {
    let mut stream = connect(api, ca).await;
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: {NAME}\r\n{header}Connection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = Vec::new();
    // The server may end the connection without a goodbye.
    let _ = stream.read_to_end(&mut answer).await;
    let answer = String::from_utf8(answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    (head.lines().next().unwrap().into(), body.into())
}

/// The update itself: the certificate from before is served, by its own end,
/// and its key is left in one place only. There is no token here, so nobody
/// could have been asked for a new one.
#[tokio::test]
async fn the_certificate_of_the_version_before_is_served_after_the_update() {
    let issued = issued(60);
    let dir = before_the_update(&issued);
    let (api, state) = (api(), Arc::new(HttpsState::default()));
    let app = Router::new()
        .route("/hello", get(async || "hello over tls"))
        // The redirect of the old `api.tls` sits on the same router (review of
        // #448): what came over TLS must not be sent to itself.
        .layer(from_fn(|request, next| {
            crate::https_redirect(request, next, NAME.to_string())
        }));
    start(&api, dir.path(), app.clone(), &state);

    let told = status(&state, |s| s.not_after.is_some()).await;
    let expected = TlsStatus {
        domain: NAME.into(),
        port: api.https_port,
        not_after: Some(issued.until),
        days_left: told.days_left,
        problem: None,
    };
    assert_eq!(told, expected);
    assert!(matches!(told.days_left, Some(59 | 60)), "{told:?}");
    let (line, body) = ask(&api, &issued.ca, "/hello", "").await;
    assert_eq!((&*line, &*body), ("HTTP/1.1 200 OK", "hello over tls"));
    assert_eq!(files(&dir), ["certificate.sealed"]);

    // The next start reads it from there.
    let (api, state) = (self::api(), Arc::new(HttpsState::default()));
    start(&api, dir.path(), app, &state);
    let told = status(&state, |s| s.not_after.is_some()).await;
    assert_eq!(told.not_after, Some(issued.until));
}

/// The access gate applies through the real :443 listener (#273,
/// access-control.md): a request through the tunnel without an Access login is
/// refused, somebody in the LAN is served. A peer that is not in the LAN cannot
/// be made over loopback, so it is looked at what the gate tells peers by:
/// without it everybody would count as loopback and the gate would be open.
#[tokio::test]
async fn the_access_gate_applies_through_the_tls_listener() {
    let issued = issued(60);
    let dir = before_the_update(&issued);
    let (api, state) = (api(), Arc::new(HttpsState::default()));
    let seen: Arc<Mutex<Vec<Option<SocketAddr>>>> = Arc::default();
    let record = Arc::clone(&seen);
    let note = move |request: Request, next: Next| {
        let peer = request.extensions().get::<ConnectInfo<SocketAddr>>();
        record.lock().unwrap().push(peer.map(|peer| peer.0));
        next.run(request)
    };
    let app = crate::router::build_router(crate::access_tests::test_state().await);
    start(&api, dir.path(), app.layer(from_fn(note)), &state);

    let (lan, _) = ask(&api, &issued.ca, "/api/v1/status", "").await;
    assert_eq!(lan, "HTTP/1.1 200 OK", "a LAN peer never logs in");
    let tunnel = "cf-connecting-ip: 203.0.113.7\r\n";
    let (line, body) = ask(&api, &issued.ca, "/api/v1/status", tunnel).await;
    assert_eq!(line, "HTTP/1.1 403 Forbidden", "{body}");
    assert!(body.contains("no_access_token"), "{body}");
    let peers = seen.lock().unwrap().clone();
    assert_eq!(peers.len(), 2);
    for peer in peers {
        assert!(peer.expect("no ConnectInfo on :443").ip().is_loopback());
    }
}

/// A certificate that is due and cannot be renewed is served on, and the
/// status says why there is no newer one.
#[tokio::test]
async fn a_missing_token_is_told_while_the_certificate_is_still_served() {
    let issued = issued(20);
    let dir = before_the_update(&issued);
    let (api, state) = (api(), Arc::new(HttpsState::default()));
    let app = Router::new().route("/hello", get(async || "hello"));
    start(&api, dir.path(), app, &state);

    let told = status(&state, |s| s.problem.is_some()).await;
    let token = dir.path().join("acme-cloudflare-token");
    let problem = format!("no Cloudflare token file at {}", token.display());
    assert_eq!(told.problem, Some(problem));
    assert_eq!(told.not_after, Some(issued.until));
    let (line, _) = ask(&api, &issued.ca, "/hello", "").await;
    assert_eq!(line, "HTTP/1.1 200 OK");
}

#[tokio::test]
async fn without_a_public_name_or_switched_off_nothing_is_bound() {
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(HttpsState::default());
    let mut api = api();
    for (hostname, told) in [(None, "\"\""), (Some(" 10.77.9.24 "), "\"10.77.9.24\"")] {
        api.acme.hostname = hostname.map(String::from);
        start(&api, dir.path(), Router::new(), &state);
        let status = state.snapshot().unwrap();
        let problem = format!("api.acme.hostname is not a public name: {told}");
        assert_eq!(status.problem, Some(problem));
        assert_eq!((status.port, status.not_after), (api.https_port, None));
    }
    let state = Arc::new(HttpsState::default());
    api.acme.enabled = false;
    api.acme.hostname = Some(NAME.into());
    start(&api, dir.path(), Router::new(), &state);
    assert_eq!(state.snapshot(), None);
    tokio::task::yield_now().await;
    std::net::TcpListener::bind(address(&api)).expect("nobody has the port");
}

/// What cannot be used is not thrown away, and a certificate that is in the
/// store already is not replaced by an old one.
#[test]
fn only_a_usable_certificate_is_carried_over_and_only_once() {
    let (first, second) = (issued(60), issued(80));
    let old = ["acme_account.json", "cert.pem", "key.pem"];
    let store = |dir: &tempfile::TempDir| Store::new(&dir.path().join("acme"));
    let carry = |dir: &tempfile::TempDir| carry_over(&store(dir), &dir.path().join("acme"), NAME);

    // The key of another certificate.
    let dir = before_the_update(&first);
    std::fs::write(dir.path().join("acme/key.pem"), &second.key).unwrap();
    let error = carry(&dir).unwrap_err();
    assert!(error.contains("do not belong together"), "{error}");
    assert_eq!(files(&dir), old);
    // One of the two is missing.
    for (missing, left) in [("key.pem", old[1]), ("cert.pem", old[2])] {
        let dir = before_the_update(&first);
        std::fs::remove_file(dir.path().join("acme").join(missing)).unwrap();
        let error = carry(&dir).unwrap_err();
        assert!(error.contains(missing), "{error}");
        assert_eq!(files(&dir), [old[0], left]);
    }
    // A new installation: nothing to say.
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(carry(&dir), Ok(false));
    assert!(!dir.path().join("acme").exists());

    // There is a newer one already.
    let dir = before_the_update(&first);
    let pem = format!("{}{}", second.chain, second.key);
    let newer = Certificate::read(pem, NAME).unwrap();
    store(&dir).keep_certificate(&newer).unwrap();
    assert_eq!(carry(&dir), Ok(false));
    let kept = store(&dir).certificate(NAME).unwrap().unwrap();
    assert_eq!(format!("{kept:?}"), format!("{newer:?}"));
    assert_eq!(files(&dir).len(), 4, "nothing was touched");
    std::fs::remove_file(dir.path().join("acme/certificate.sealed")).unwrap();
    assert_eq!(carry(&dir), Ok(true));
    assert_eq!(files(&dir), ["certificate.sealed"]);
}

#[test]
fn the_https_address_follows_the_api_bind() {
    let mut api = ApiConfig::default();
    for (bind, expected) in [
        ("0.0.0.0", "0.0.0.0:443"),
        ("10.77.9.24", "10.77.9.24:443"),
        ("not an ip", "0.0.0.0:443"),
    ] {
        api.bind = bind.into();
        assert_eq!(address(&api), expected.parse().unwrap());
    }
}

#[test]
fn the_days_left_are_whole_and_negative_after_the_end() {
    let state = HttpsState::default();
    assert_eq!(state.snapshot_at(0), None);
    let mut https = Https {
        name: NAME.into(),
        until: None,
        error: None,
    };
    state.tell(443, https.clone());
    assert_eq!(state.snapshot_at(0).unwrap().days_left, None);
    https.until = Some(1_000_000);
    state.tell(443, https);
    for (now, days) in [
        (1_000_000 - 3 * DAY, 3),
        (1_000_001 - 3 * DAY, 2),
        (1_000_001, -1),
    ] {
        assert_eq!(state.snapshot_at(now).unwrap().days_left, Some(days));
    }
}

#[tokio::test]
async fn the_status_endpoint_reports_the_certificate() {
    use tower::ServiceExt as _;
    let app = crate::access_tests::test_state().await;
    let ask = || async {
        let peer: SocketAddr = "127.0.0.1:50000".parse().unwrap();
        let request = Request::get("/api/v1/status").extension(ConnectInfo(peer));
        let request = request.body(axum::body::Body::empty()).unwrap();
        let router = crate::router::build_router(app.clone());
        let answer = router.oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(answer.into_body(), 1 << 20).await;
        serde_json::from_slice::<serde_json::Value>(&body.unwrap()).unwrap()
    };
    assert_eq!(ask().await["tls"], serde_json::Value::Null);
    let until = Some(u64::try_from(seconds() + 20 * DAY + 60).unwrap());
    let error = Some("HTTP 500".to_string());
    app.tls.tell(
        443,
        Https {
            name: NAME.into(),
            until,
            error,
        },
    );
    let expected = serde_json::json!({
        "domain": NAME, "port": 443, "not_after": until, "days_left": 20, "problem": "HTTP 500",
    });
    assert_eq!(ask().await["tls"], expected);
}
