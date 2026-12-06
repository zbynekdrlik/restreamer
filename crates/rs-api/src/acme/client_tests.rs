//! Tests of `client.rs` (#448, from fohmixer `acme/tests.rs`): the real ACME
//! client (instant-acme) against the local ACME CA double (`double.rs`) and
//! the Cloudflare DNS API double — only the external HTTP is doubled — the
//! keeper, and its pure decisions.

use std::sync::Arc;
use std::time::Duration;

use instant_acme::RetryPolicy;

use super::double::{self as ca_double, SharedCa};
use super::*;
use crate::acme::cert::{CertInfo, now_secs};
use crate::acme::cloudflare::double::{self as cf, Shared as CfApi};
use crate::acme::test_certs::{TestCa, handshake};

const NAME: &str = "box.example.org";
const DAY: i64 = 86_400;

fn cf_secret() -> String {
    "c".repeat(24)
}

/// The two doubles and an ACME client of NAME pointed at them, with the
/// Cloudflare token file written when `set_token`.
async fn setup(dir: &std::path::Path, set_token: bool) -> (Acme, CfApi, SharedCa) {
    let (cf_base, cf_api) = cf::start(&cf_secret(), &[("example.org", "zone-1")]).await;
    let (directory, ca) = ca_double::start(Arc::clone(&cf_api)).await;
    let token_file = dir.join("acme-cloudflare-token");
    if set_token {
        std::fs::write(&token_file, format!("{}\n", cf_secret())).unwrap();
    }
    let cfg = rs_core::config::AcmeConfig {
        enabled: true,
        hostname: Some(NAME.into()),
        email: Some("owner@example.org".into()),
        directory,
        propagation_s: 0,
        ..Default::default()
    };
    let mut acme = Acme::new(NAME, &cfg, dir.join("acme"), token_file);
    assert_eq!(acme.cloudflare_api, crate::acme::cloudflare::API);
    acme.cloudflare_api = cf_base;
    acme.retry = RetryPolicy::new()
        .initial_delay(Duration::from_millis(10))
        .timeout(Duration::from_secs(5));
    (acme, cf_api, ca)
}

fn count(ca: &SharedCa, request: &str) -> usize {
    ca.lock()
        .unwrap()
        .requests
        .iter()
        .filter(|r| r.as_str() == request)
        .count()
}

fn listener() -> Https {
    Https::bind("127.0.0.1:0".parse().unwrap(), axum::Router::new()).unwrap()
}

fn enabled_state() -> TlsState {
    let state = TlsState::default();
    state.enable(NAME, 443);
    state
}

#[tokio::test]
async fn a_certificate_comes_by_dns01_and_the_record_goes_again() {
    let dir = tempfile::tempdir().unwrap();
    let (acme, cf_api, ca) = setup(dir.path(), true).await;
    let pem = acme.issue().await.unwrap();
    assert_eq!(pem.info.names, vec![NAME.to_string()]);
    assert!(pem.info.not_after > now_secs());
    assert!(pem.chain.contains("BEGIN CERTIFICATE"));
    assert!(pem.key.contains("PRIVATE KEY"));
    {
        let cf_state = cf_api.lock().unwrap();
        assert!(cf_state.records.is_empty(), "no record stays");
        assert!(
            cf_state
                .calls
                .iter()
                .any(|c| c == "POST /zones/zone-1/dns_records"),
            "{:?}",
            cf_state.calls
        );
        assert!(
            cf_state
                .calls
                .iter()
                .any(|c| c.starts_with("DELETE /zones/zone-1/dns_records/rec"))
        );
    }
    let accounts = ca.lock().unwrap().new_accounts.clone();
    assert_eq!(accounts.len(), 1);
    assert_eq!(
        accounts[0]["contact"],
        serde_json::json!(["mailto:owner@example.org"])
    );
    assert!(acme.account_path().is_file(), "the account is stored");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(acme.account_path())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "the account key is owner-only");
    }
    // A second certificate reuses the stored account.
    acme.issue().await.unwrap();
    assert_eq!(count(&ca, "POST /new-account"), 1);
    assert_eq!(count(&ca, "POST /new-order"), 2);
}

#[tokio::test]
async fn a_record_a_crashed_attempt_left_is_removed_first() {
    let dir = tempfile::tempdir().unwrap();
    let (acme, cf_api, _ca) = setup(dir.path(), true).await;
    let fqdn = format!("_acme-challenge.{NAME}");
    let ours = crate::acme::cloudflare::TXT_COMMENT.to_string();
    cf_api
        .lock()
        .unwrap()
        .records
        .insert("stale".into(), (fqdn.clone(), "old-value".into(), ours));
    // A record another ACME client made is left alone.
    cf_api.lock().unwrap().records.insert(
        "foreign".into(),
        (fqdn.clone(), "theirs".into(), "certbot".into()),
    );
    acme.issue().await.unwrap();
    let records = cf_api.lock().unwrap().records.clone();
    assert_eq!(records.keys().collect::<Vec<_>>(), vec!["foreign"]);
    let calls = cf_api.lock().unwrap().calls.clone();
    assert!(calls.contains(&"DELETE /zones/zone-1/dns_records/stale".to_string()));
    assert!(!calls.contains(&"DELETE /zones/zone-1/dns_records/foreign".to_string()));
}

#[tokio::test]
async fn a_refused_challenge_is_an_error_and_the_record_still_goes() {
    let dir = tempfile::tempdir().unwrap();
    let (acme, cf_api, ca) = setup(dir.path(), true).await;
    ca.lock().unwrap().refuse_challenges = true;
    let error = acme.issue().await.unwrap_err();
    assert!(error.starts_with("ACME challenge: "), "{error}");
    assert!(
        error.contains("no TXT record with the key authorization"),
        "{error}"
    );
    assert!(
        cf_api.lock().unwrap().records.is_empty(),
        "removed after the failure too"
    );
}

#[tokio::test]
async fn without_a_token_file_nothing_is_asked_of_anyone() {
    let dir = tempfile::tempdir().unwrap();
    let (acme, cf_api, ca) = setup(dir.path(), false).await;
    let error = acme.issue().await.unwrap_err();
    assert!(
        error.starts_with("reading the Cloudflare token file"),
        "{error}"
    );
    assert!(cf_api.lock().unwrap().calls.is_empty());
    assert!(ca.lock().unwrap().requests.is_empty());
}

#[tokio::test]
async fn cloudflare_errors_stop_the_attempt_before_the_ca() {
    let dir = tempfile::tempdir().unwrap();
    let (mut acme, cf_api, ca) = setup(dir.path(), true).await;
    acme.name = "box.elsewhere.org".into();
    let error = acme.issue().await.unwrap_err();
    assert!(
        error.starts_with("no Cloudflare zone for box.elsewhere.org"),
        "{error}"
    );
    acme.name = NAME.into();
    cf_api.lock().unwrap().fail = Some((500, "Internal error".into()));
    let error = acme.issue().await.unwrap_err();
    assert!(error.ends_with("HTTP 500: Internal error"), "{error}");
    assert!(ca.lock().unwrap().requests.is_empty());
    // A wrong token: Cloudflare refuses, and the error never quotes it.
    cf_api.lock().unwrap().fail = None;
    std::fs::write(&acme.token_file, "wrong-token-value").unwrap();
    let error = acme.issue().await.unwrap_err();
    assert!(error.ends_with("HTTP 403: Authentication error"), "{error}");
    assert!(!error.contains("wrong-token-value"), "{error}");
}

#[tokio::test]
async fn another_directory_or_a_corrupt_file_gets_a_new_account() {
    let dir = tempfile::tempdir().unwrap();
    let (mut acme, cf_api, ca) = setup(dir.path(), true).await;
    acme.cfg.email = None;
    acme.issue().await.unwrap();
    let accounts = ca.lock().unwrap().new_accounts.clone();
    assert_eq!(accounts[0]["contact"], serde_json::json!([]));
    // Another CA (staging -> production): a new account there.
    let (other, other_ca) = ca_double::start(Arc::clone(&cf_api)).await;
    acme.cfg.directory = other;
    acme.issue().await.unwrap();
    assert_eq!(count(&other_ca, "POST /new-account"), 1);
    // Back to the first CA with a corrupt account file: a new account.
    let first = ca.lock().unwrap().base.clone();
    acme.cfg.directory = format!("{first}/directory");
    std::fs::write(acme.account_path(), b"{not json").unwrap();
    acme.issue().await.unwrap();
    assert_eq!(count(&ca, "POST /new-account"), 2);
    // An account file that cannot be read is an error, never replaced.
    std::fs::remove_file(acme.account_path()).unwrap();
    std::fs::create_dir(acme.account_path()).unwrap();
    assert!(
        acme.issue()
            .await
            .unwrap_err()
            .starts_with("reading the ACME account")
    );
}

#[test]
fn an_https_directory_uses_the_verified_client() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = rs_core::config::AcmeConfig::default();
    assert_eq!(cfg.directory, rs_core::config::LETS_ENCRYPT_DIRECTORY);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _inside = runtime.enter();
    let acme = Acme::new(NAME, &cfg, dir.path().into(), dir.path().join("t"));
    assert!(acme.builder().is_ok());
}

#[tokio::test]
async fn the_keeper_gets_stores_and_serves_a_certificate() {
    let dir = tempfile::tempdir().unwrap();
    let (acme, _cf, ca) = setup(dir.path(), true).await;
    let store = CertStore::new(&acme.dir);
    let https = Arc::new(listener());
    let state = Arc::new(enabled_state());
    let task = tokio::spawn(keep(acme, Arc::clone(&https), Arc::clone(&state)));
    for _ in 0..500 {
        if https.serving() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    task.abort();
    assert!(https.serving());
    assert!(matches!(store.stored(NAME), Stored::Serve(_)));
    let ca_pem = ca.lock().unwrap().test_ca.pem.clone();
    let served = handshake(https.addr(), NAME, &ca_pem).await.unwrap();
    let status = state.snapshot().unwrap();
    assert!(status.serving);
    assert_eq!(status.not_after, Some(served.not_after));
    assert_eq!(status.cert_names, vec![NAME.to_string()]);
    assert_eq!(status.last_result.as_deref(), Some("ok"));
    assert!(status.last_success.is_some() && status.last_attempt.is_some());
    assert_eq!(status.failures, 0);
    https.stop(Duration::from_millis(10));
    assert!(https.stopped(Duration::from_secs(5)).await);
}

#[tokio::test]
async fn a_kept_certificate_asks_nothing_and_is_checked_again_in_twelve_hours() {
    let dir = tempfile::tempdir().unwrap();
    let (acme, cf_api, ca) = setup(dir.path(), true).await;
    let store = CertStore::new(&acme.dir);
    store.save(&TestCa::new().pem(NAME, 60)).unwrap();
    let (https, state) = (listener(), enabled_state());
    assert_eq!(acme.step(&store, &https, &state).await, CHECK_EVERY);
    assert!(ca.lock().unwrap().requests.is_empty());
    assert!(cf_api.lock().unwrap().calls.is_empty());
    assert_eq!(state.snapshot().unwrap().last_attempt, None);
    // 29 days left: due, renewed.
    store.save(&TestCa::new().pem(NAME, 29)).unwrap();
    assert_eq!(acme.step(&store, &https, &state).await, CHECK_EVERY);
    assert_eq!(count(&ca, "POST /new-order"), 1);
    let Stored::Serve(renewed) = store.stored(NAME) else {
        panic!("a renewed certificate is stored");
    };
    assert!(renewed.info.not_after > now_secs() + 30 * DAY);
    https.stop(Duration::from_millis(10));
    assert!(https.stopped(Duration::from_secs(5)).await);
}

#[tokio::test]
async fn a_failed_attempt_is_counted_and_keeps_the_served_certificate() {
    let dir = tempfile::tempdir().unwrap();
    let (acme, _cf, ca) = setup(dir.path(), true).await;
    let store = CertStore::new(&acme.dir);
    let (https, state) = (listener(), enabled_state());
    // The old certificate, 10 days left, is stored and served.
    let old_ca = TestCa::new();
    let old = old_ca.pem(NAME, 10);
    store.save(&old).unwrap();
    https.set_cert(&old).unwrap();
    state.served(&old.info);
    // The CA refuses the challenge: retried after a minute, then two.
    ca.lock().unwrap().refuse_challenges = true;
    assert_eq!(acme.step(&store, &https, &state).await, FIRST_RETRY);
    assert_eq!(acme.step(&store, &https, &state).await, retry_delay(2));
    let status = state.snapshot().unwrap();
    assert_eq!(status.failures, 2);
    assert!(
        status
            .last_result
            .as_deref()
            .unwrap()
            .starts_with("error: ACME challenge"),
        "{status:?}"
    );
    assert_eq!(
        status.not_after,
        Some(old.info.not_after),
        "the old one stays"
    );
    assert!(matches!(status.days_left, Some(9..=10)), "{status:?}");
    let served = handshake(https.addr(), NAME, &old_ca.pem).await.unwrap();
    assert_eq!(served.not_after, old.info.not_after);
    assert_eq!(
        store.load(NAME).unwrap().unwrap().unwrap(),
        old,
        "stored too"
    );
    // The CA works again: the next attempt serves its certificate.
    ca.lock().unwrap().refuse_challenges = false;
    assert_eq!(acme.step(&store, &https, &state).await, CHECK_EVERY);
    let status = state.snapshot().unwrap();
    assert_eq!(
        (status.failures, status.last_result.as_deref()),
        (0, Some("ok"))
    );
    let ca_pem = ca.lock().unwrap().test_ca.pem.clone();
    let served = handshake(https.addr(), NAME, &ca_pem).await.unwrap();
    assert!(served.not_after > now_secs() + 30 * DAY, "{served:?}");
    https.stop(Duration::from_millis(10));
    assert!(https.stopped(Duration::from_secs(5)).await);
}

#[tokio::test]
async fn an_attempt_that_never_ends_is_cut_off() {
    let dir = tempfile::tempdir().unwrap();
    let (mut acme, _cf, _ca) = setup(dir.path(), true).await;
    acme.cfg.propagation_s = 3600;
    acme.attempt_limit = Duration::from_millis(300);
    let store = CertStore::new(&acme.dir);
    let (https, state) = (listener(), enabled_state());
    assert_eq!(acme.renew(&store, &https, &state).await, Err(FIRST_RETRY));
    let result = state.snapshot().unwrap().last_result.unwrap();
    assert_eq!(result, "error: the attempt did not end within 300ms");
    assert!(!https.serving());
}

#[test]
fn failed_attempts_are_retried_after_a_minute_doubling_to_six_hours() {
    let min = |m: u64| Duration::from_secs(60 * m);
    assert_eq!(retry_delay(0), min(1));
    assert_eq!(retry_delay(1), min(1));
    assert_eq!(retry_delay(2), min(2));
    assert_eq!(retry_delay(3), min(4));
    assert_eq!(retry_delay(9), min(256));
    assert_eq!(retry_delay(10), min(360));
    assert_eq!(retry_delay(u32::MAX), min(360));
    assert_eq!(FIRST_RETRY, min(1));
    assert_eq!(MAX_RETRY, min(360));
    assert_eq!(CHECK_EVERY, min(720));
}

#[test]
fn an_attempt_is_cut_off_far_beyond_a_slow_one_that_works() {
    assert_eq!(CA_CHECK, Duration::from_secs(120));
    assert_eq!(ATTEMPT_LIMIT, Duration::from_secs(1800));
    let slowest = Duration::from_secs(300) + 2 * CA_CHECK + 10 * crate::acme::cloudflare::TIMEOUT;
    assert!(ATTEMPT_LIMIT > slowest, "{slowest:?}");
    assert_eq!(
        cut_off(ATTEMPT_LIMIT),
        "the attempt did not end within 1800s"
    );
}

#[test]
fn a_stored_account_counts_for_its_own_directory_only() {
    let directory = "https://ca.example/directory";
    let bytes = serde_json::to_vec(&serde_json::json!({
        "directory": directory,
        "credentials": {
            "id": "https://ca.example/acct/1",
            "key_pkcs8": "AAAA",
            "directory": directory,
        },
    }))
    .unwrap();
    assert!(stored_account(&bytes, directory).is_some());
    assert!(stored_account(&bytes, "https://other.example/directory").is_none());
    assert!(stored_account(b"{not json", directory).is_none());
    // The key in a file of another shape never reaches the log.
    let quoted = "QUOTEDVALUE";
    let odd = format!(r#"{{"directory": "{directory}", "credentials": "{quoted}"}}"#);
    let error = serde_json::from_str::<StoredAccount>(&odd)
        .err()
        .expect("a string is no account");
    assert!(
        error.to_string().contains(quoted),
        "serde quotes it: {error}"
    );
    let problem = parse_problem(&error);
    assert!(!problem.contains(quoted), "{problem}");
    assert!(
        problem.starts_with("Data error at line 1 column "),
        "{problem}"
    );
}

#[test]
fn a_certificate_is_kept_until_thirty_days_are_left() {
    let now = 1_000_000_000;
    let pem = |days: i64| {
        Stored::Serve(Box::new(Pem {
            chain: String::new(),
            key: String::new(),
            info: CertInfo {
                names: vec![NAME.into()],
                not_after: now + days * DAY,
            },
        }))
    };
    assert_eq!(plan(&pem(60), now), Plan::Keep);
    assert_eq!(plan(&pem(30), now), Plan::Keep);
    assert_eq!(plan(&pem(29), now), Plan::Obtain);
    assert_eq!(plan(&Stored::Missing, now), Plan::Obtain);
    assert_eq!(plan(&Stored::Unusable("x".into()), now), Plan::Obtain);
}
