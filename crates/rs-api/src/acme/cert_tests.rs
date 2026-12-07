//! Tests of `cert.rs` (#448, from fohmixer `tls.rs`).

use super::*;
use crate::acme::test_certs::TestCa;

const DAY: i64 = 24 * 60 * 60;
const NAME: &str = "box.example.org";

fn now() -> i64 {
    now_secs()
}

#[test]
fn the_info_names_the_certificate_and_its_end() {
    let ca = TestCa::new();
    let end = now() + 90 * DAY;
    let (chain, _) = ca.leaf(&[NAME, "other.example.org"], now() - DAY, end);
    let info = cert_info(&chain).unwrap();
    assert_eq!(
        info.names,
        vec![NAME.to_string(), "other.example.org".to_string()]
    );
    assert_eq!(info.not_after, end);
    assert!(info.covers(NAME));
    assert!(info.covers("BOX.example.ORG"));
    assert!(!info.covers("example.org"));
    assert!(!info.covers("x.box.example.org"));
    // The chain's first certificate counts (a leaf, then the CA).
    let with_ca = format!("{chain}{}", ca.pem);
    assert_eq!(cert_info(&with_ca).unwrap(), info);
    assert!(cert_info(&ca.pem).unwrap().names.is_empty());
}

#[test]
fn bad_chains_are_errors() {
    assert_eq!(cert_info("").unwrap_err(), "the chain holds no certificate");
    let error =
        cert_info("-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n").unwrap_err();
    assert!(error.starts_with("the chain does not parse"), "{error}");
    let garbage = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
    assert!(
        cert_info(garbage)
            .unwrap_err()
            .starts_with("the certificate does not parse")
    );
}

#[test]
fn renewal_is_due_under_thirty_days() {
    let info = |left: i64| CertInfo {
        names: vec![],
        not_after: 1_000_000_000 + left,
    };
    let at = 1_000_000_000;
    assert!(!info(30 * DAY).renewal_due(at));
    assert!(info(30 * DAY - 1).renewal_due(at));
    assert!(info(-DAY).renewal_due(at));
    assert_eq!(RENEW_BEFORE_SECS, 2_592_000);
    assert_eq!(info(30 * DAY).days_left(at), 30);
    assert_eq!(info(30 * DAY - 1).days_left(at), 29);
    assert_eq!(info(0).days_left(at), 0);
    assert_eq!(info(-1).days_left(at), -1);
    assert_eq!(info(DAY + 1).days_left(at + 1), 1);
}

#[test]
fn a_matching_pair_makes_a_config_and_a_foreign_key_does_not() {
    let ca = TestCa::new();
    let (chain, key) = ca.leaf(&[NAME], now() - DAY, now() + 90 * DAY);
    let config = server_config(certified_key(&chain, &key).unwrap()).unwrap();
    assert_eq!(config.alpn_protocols, vec![b"http/1.1".to_vec()]);
    let (_, other_key) = ca.leaf(&[NAME], now() - DAY, now() + 90 * DAY);
    let error = certified_key(&chain, &other_key).unwrap_err();
    assert!(
        error.starts_with("the certificate and the key do not go together"),
        "{error}"
    );
    assert!(
        certified_key(&chain, "not a key")
            .unwrap_err()
            .starts_with("the private key does not parse")
    );
    assert!(certified_key("", &key).is_err());
    let pem = checked(chain.clone(), key.clone(), NAME).unwrap();
    assert_eq!(pem.info.names, vec![NAME.to_string()]);
    assert_eq!(
        checked(chain, key, "other.example.org").unwrap_err(),
        "the certificate names [\"box.example.org\"], not other.example.org"
    );
    let shown = format!("{pem:?}");
    assert!(!shown.contains("PRIVATE KEY"), "Debug never shows the key");
    assert!(shown.starts_with("Pem { info: CertInfo"), "{shown}");
}

#[test]
fn the_store_saves_and_loads_a_checked_pair() {
    let dir = tempfile::tempdir().unwrap();
    let store = CertStore::new(&dir.path().join("acme"));
    assert!(store.load(NAME).unwrap().is_none());
    assert!(matches!(store.stored(NAME), Stored::Missing));
    let ca = TestCa::new();
    let pem = ca.pem(NAME, 90);
    store.save(&pem).unwrap();
    assert_eq!(store.cert_path(), dir.path().join("acme").join("cert.pem"));
    assert_eq!(store.key_path(), dir.path().join("acme").join("key.pem"));
    assert_eq!(store.load(NAME).unwrap().unwrap().unwrap(), pem);
    assert!(matches!(store.stored(NAME), Stored::Serve(p) if *p == pem));
    // Another configured name: the stored one is refused, not served.
    assert!(matches!(
        store.stored("new.example.org"),
        Stored::Unusable(_)
    ));
    // A second save replaces the pair whole.
    let newer = ca.pem(NAME, 80);
    store.save(&newer).unwrap();
    assert_eq!(store.load(NAME).unwrap().unwrap().unwrap(), newer);
    // Only a chain, no key: nothing stored.
    std::fs::remove_file(store.key_path()).unwrap();
    assert!(store.load(NAME).unwrap().is_none());
    // An unreadable file is an error.
    std::fs::create_dir(store.key_path()).unwrap();
    assert!(store.load(NAME).is_err());
    assert!(matches!(store.stored(NAME), Stored::Unusable(_)));
}

#[cfg(unix)]
#[test]
fn the_stored_key_is_owner_only() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let store = CertStore::new(dir.path());
    store.save(&TestCa::new().pem(NAME, 90)).unwrap();
    let mode = |p: std::path::PathBuf| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(store.key_path()), 0o600);
    assert_ne!(mode(store.cert_path()), 0o600, "the chain is public");
}
