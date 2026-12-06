//! The dashboard's own HTTPS for its public name (#448): a Let's Encrypt
//! certificate by DNS-01 through Cloudflare, renewed in-process, served on
//! `api.https_port` (443) next to the plain `http://<ip>:8910`, which stays
//! the emergency path. Ported from fohmixer (the house standard, fohmixer#17
//! / #26): `tls.rs` -> [`cert`], `https.rs` -> [`https`], `acme.rs` ->
//! [`client`], `cloudflare.rs` -> [`cloudflare`].
//!
//! Off unless `api.acme.enabled`. With it on, a missing hostname, a missing
//! token file or a port that cannot be bound turns the feature off with one
//! warning and a `problem` in `/api/v1/status`; :8910 is never affected.

pub mod cert;
pub mod client;
pub mod cloudflare;
pub mod https;
pub mod state;

#[cfg(test)]
pub(crate) mod test_certs;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use rs_core::config::ApiConfig;

pub use state::TlsState;

/// `path` as configured: absolute as is, relative under `config_dir`.
pub fn resolve(path: &str, config_dir: &Path) -> PathBuf {
    let p = Path::new(path);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        config_dir.join(p)
    }
}

/// The HTTPS address: `api.bind`'s address (the same interfaces as :8910)
/// on `api.https_port`.
pub fn https_addr(api: &ApiConfig) -> SocketAddr {
    let ip = api
        .bind
        .parse::<IpAddr>()
        .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    SocketAddr::new(ip, api.https_port)
}

/// The feature stays off because of `problem`: one warning, the reason in
/// the status, no listener.
fn turned_off(state: &TlsState, problem: String) -> Option<Arc<https::Https>> {
    tracing::warn!("HTTPS (#448) is off: {problem}; http on api.port keeps working");
    state.set_problem(Some(problem));
    None
}

/// Starts the HTTPS listener for `app` and the renewal task when
/// `api.acme.enabled`: the listener, or `None` when the feature is off (see
/// the module doc). A stored certificate for the name is served at once.
/// Inside a tokio runtime.
pub fn start(
    api: &ApiConfig,
    config_dir: &Path,
    app: Router,
    state: &Arc<TlsState>,
) -> Option<Arc<https::Https>> {
    start_for(api, config_dir, app, state, cfg!(unix))
}

/// Why the feature cannot run on this platform, or `None` on Unix. The key
/// files (`key.pem`, `acme_account.json`) are written owner-only (0600) only
/// on Unix; on Windows they would inherit the folder's ACL, so the feature is
/// refused there until that is handled.
pub(crate) fn platform_problem(unix: bool) -> Option<String> {
    (!unix).then(|| {
        "api.acme is Linux-only for now: the private key files would not be \
         owner-only on this platform"
            .to_string()
    })
}

/// [`start`] with the platform given (`unix`), so both branches are tested
/// on every platform.
pub(crate) fn start_for(
    api: &ApiConfig,
    config_dir: &Path,
    app: Router,
    state: &Arc<TlsState>,
    unix: bool,
) -> Option<Arc<https::Https>> {
    let cfg = &api.acme;
    if !cfg.enabled {
        return None;
    }
    let hostname = cfg.hostname.as_deref().map(str::trim).unwrap_or_default();
    state.enable(hostname, api.https_port);
    if let Some(problem) = platform_problem(unix) {
        return turned_off(state, problem);
    }
    if hostname.is_empty() {
        return turned_off(state, "api.acme.hostname is not set".to_string());
    }
    let token_file = resolve(&cfg.token_file, config_dir);
    if !token_file.is_file() {
        return turned_off(
            state,
            format!("no Cloudflare token file at {}", token_file.display()),
        );
    }
    let addr = https_addr(api);
    let listener = match https::Https::bind(addr, app) {
        Ok(listener) => Arc::new(listener),
        Err(e) => return turned_off(state, format!("cannot listen on {addr}: {e}")),
    };
    let cert_dir = resolve(&cfg.cert_dir, config_dir);
    let store = cert::CertStore::new(&cert_dir);
    match store.stored(hostname) {
        cert::Stored::Serve(pem) => match listener.set_cert(&pem) {
            Ok(()) => state.served(&pem.info),
            Err(why) => tracing::warn!("HTTPS: the stored certificate is not served: {why}"),
        },
        cert::Stored::Unusable(why) => {
            tracing::warn!(dir = %cert_dir.display(), "HTTPS: the stored certificate is unusable ({why}); getting a new one")
        }
        cert::Stored::Missing => {
            tracing::info!(dir = %cert_dir.display(), "HTTPS: no stored certificate yet")
        }
    }
    tracing::info!(name = hostname, %addr, "HTTPS (#448) on, renewal checked every 12 h");
    let acme = client::Acme::new(hostname, cfg, cert_dir, token_file);
    tokio::spawn(client::keep(acme, Arc::clone(&listener), Arc::clone(state)));
    Some(listener)
}

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;
