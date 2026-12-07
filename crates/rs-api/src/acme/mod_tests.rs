//! Tests of the start-up wiring (#448): when the feature stays off, that a
//! stored certificate is served at once on the HTTPS listener (with the real
//! router behind it), and that `GET /api/v1/status` reports the state.

use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use tower::ServiceExt as _;

use super::*;
use crate::acme::test_certs::{TestCa, handshake, https_get};

const NAME: &str = "box.example.org";

/// An `api` section with the feature on for NAME on a free loopback port.
fn api() -> ApiConfig {
    ApiConfig {
        bind: "127.0.0.1".into(),
        https_port: 0,
        acme: rs_core::config::AcmeConfig {
            enabled: true,
            hostname: Some(NAME.into()),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn router() -> Router {
    Router::new().route("/hello", axum::routing::get(|| async { "hello" }))
}

/// The start-up wiring on a Unix host, on every test platform (the Windows
/// refusal has its own tests below).
fn start(
    api: &ApiConfig,
    config_dir: &Path,
    app: Router,
    state: &Arc<TlsState>,
) -> Option<Arc<https::Https>> {
    start_for(api, config_dir, app, state, true)
}

/// Linux-only for now: on Windows the key files would not be owner-only, so
/// the feature refuses to start there with a clear status problem, and binds
/// nothing.
#[tokio::test]
async fn off_unix_the_feature_refuses_to_start_with_a_reason() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("acme-cloudflare-token"), "t").unwrap();
    let state = Arc::new(TlsState::default());
    assert!(start_for(&api(), dir.path(), router(), &state, false).is_none());
    let status = state.snapshot().unwrap();
    assert_eq!(status.problem, platform_problem(false));
    assert!(
        status.problem.as_deref().unwrap().contains("Linux-only"),
        "{status:?}"
    );
    assert!(!status.serving);
    assert_eq!(platform_problem(true), None);
}

/// The real entry point applies this platform's rule.
#[tokio::test]
async fn the_entry_point_applies_this_platforms_rule() {
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(TlsState::default());
    assert!(super::start(&api(), dir.path(), router(), &state).is_none());
    let problem = state.snapshot().unwrap().problem.unwrap();
    if cfg!(unix) {
        assert!(problem.starts_with("no Cloudflare token file"), "{problem}");
    } else {
        assert_eq!(Some(problem), platform_problem(false));
    }
}

#[test]
fn relative_paths_resolve_under_the_config_dir() {
    let dir = Path::new("/home/newlevel/.config/restreamer");
    let defaults = rs_core::config::AcmeConfig::default();
    assert_eq!(
        resolve(&defaults.token_file, dir),
        dir.join("acme-cloudflare-token")
    );
    assert_eq!(resolve(&defaults.cert_dir, dir), dir.join("acme"));
    assert_eq!(resolve("/srv/t", dir), PathBuf::from("/srv/t"));
}

#[test]
fn the_https_address_follows_the_api_bind() {
    let mut api = ApiConfig::default();
    assert!(!api.acme.enabled, "off by default");
    assert_eq!(api.https_port, 443);
    api.bind = "0.0.0.0".into();
    assert_eq!(https_addr(&api), "0.0.0.0:443".parse().unwrap());
    api.bind = "10.77.9.204".into();
    assert_eq!(https_addr(&api), "10.77.9.204:443".parse().unwrap());
    api.bind = "not an ip".into();
    assert_eq!(https_addr(&api), "0.0.0.0:443".parse().unwrap());
}

#[tokio::test]
async fn disabled_starts_nothing_and_reports_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(TlsState::default());
    let mut api = api();
    api.acme.enabled = false;
    assert!(start(&api, dir.path(), router(), &state).is_none());
    assert_eq!(state.snapshot(), None);
}

#[tokio::test]
async fn a_missing_token_file_or_hostname_turns_it_off_with_a_reason() {
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(TlsState::default());
    assert!(start(&api(), dir.path(), router(), &state).is_none());
    let status = state.snapshot().unwrap();
    let token = dir.path().join("acme-cloudflare-token");
    assert_eq!(
        status.problem,
        Some(format!("no Cloudflare token file at {}", token.display()))
    );
    assert!(!status.serving);
    let mut no_name = api();
    no_name.acme.hostname = Some("  ".into());
    assert!(start(&no_name, dir.path(), router(), &state).is_none());
    let status = state.snapshot().unwrap();
    assert_eq!(
        status.problem.as_deref(),
        Some("api.acme.hostname is not set")
    );
}

#[tokio::test]
async fn a_port_that_cannot_be_bound_turns_it_off_with_a_reason() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("acme-cloudflare-token"), "t\n").unwrap();
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut api = api();
    api.https_port = taken.local_addr().unwrap().port();
    let state = Arc::new(TlsState::default());
    assert!(start(&api, dir.path(), router(), &state).is_none());
    let problem = state.snapshot().unwrap().problem.unwrap();
    assert!(
        problem.starts_with("cannot listen on 127.0.0.1:"),
        "{problem}"
    );
}

#[tokio::test]
async fn a_stored_certificate_is_served_at_once_with_the_app_behind_it() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("acme-cloudflare-token"), "t\n").unwrap();
    let ca = TestCa::new();
    let pem = ca.pem(NAME, 60);
    cert::CertStore::new(&dir.path().join("acme"))
        .save(&pem)
        .unwrap();
    let state = Arc::new(TlsState::default());
    let https = start(&api(), dir.path(), router(), &state).expect("on");
    assert!(https.serving());
    let served = handshake(https.addr(), NAME, &ca.pem).await.unwrap();
    assert_eq!(served, pem.info);
    let (status_line, body) = https_get(https.addr(), NAME, &ca.pem, "/hello")
        .await
        .unwrap();
    assert_eq!(status_line, "HTTP/1.1 200 OK");
    assert_eq!(body, "hello");
    let status = state.snapshot().unwrap();
    assert!(status.serving);
    assert_eq!(status.problem, None);
    assert_eq!(status.not_after, Some(pem.info.not_after));
    // 60 days left: kept, so no attempt was made.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(state.snapshot().unwrap().last_attempt, None);
    https.stop(Duration::from_millis(10));
    assert!(https.stopped(Duration::from_secs(5)).await);
}

#[tokio::test]
async fn the_status_endpoint_reports_the_certificate_state() {
    let app_state = crate::access_tests::test_state().await;
    let get_status = |state: crate::state::AppState| async move {
        let response = crate::router::build_router(state)
            .oneshot(
                Request::get("/api/v1/status")
                    .extension(axum::extract::ConnectInfo(
                        "127.0.0.1:50000".parse::<SocketAddr>().unwrap(),
                    ))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
    };
    // Disabled: `tls` is null.
    let json = get_status(app_state.clone()).await;
    assert_eq!(json["tls"], serde_json::Value::Null);
    // On, serving, one failed renewal.
    app_state.tls.enable(NAME, 443);
    let pem = TestCa::new().pem(NAME, 20);
    app_state.tls.served(&pem.info);
    app_state.tls.attempt(1_700_000_000);
    app_state.tls.attempt_failed("HTTP 500: Internal error");
    let json = get_status(app_state.clone()).await;
    let tls = &json["tls"];
    assert_eq!(tls["domain"], NAME);
    assert_eq!(tls["port"], 443);
    assert_eq!(tls["serving"], true);
    assert_eq!(tls["not_after"], pem.info.not_after);
    assert!(matches!(tls["days_left"].as_i64(), Some(19..=20)), "{tls}");
    assert_eq!(tls["last_attempt"], 1_700_000_000_i64);
    assert_eq!(tls["last_result"], "error: HTTP 500: Internal error");
    assert_eq!(tls["failures"], 1);
    assert_eq!(tls["cert_names"], serde_json::json!([NAME]));
    // The typed model reads it back (the Tauri / UI side of the contract).
    let typed: rs_core::models::ServiceStatus = serde_json::from_value(json).unwrap();
    assert_eq!(typed.tls.unwrap().domain, NAME);
}
