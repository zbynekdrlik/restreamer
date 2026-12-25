//! The dashboard's own HTTPS for its public name (#448): a Let's Encrypt
//! certificate by DNS-01 through Cloudflare on `api.https_port` (443), next to
//! the plain `http://<ip>:8910`, which stays the emergency path. The listener,
//! the certificate and its renewal are `wstack-https` (#480); here is what it
//! is started with and what the status says of it.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use rs_core::config::ApiConfig;
use rs_core::models::TlsStatus;
use tracing::{info, warn};
use wstack_https::{Certificate, Https, Site, Store};

/// Under the config directory: what outlives a restart.
const FOLDER: &str = "acme";
/// How versions up to 0.29 kept the certificate and the account there.
const OLD_CHAIN: &str = "cert.pem";
const OLD_KEY: &str = "key.pem";
const OLD_ACCOUNT: &str = "acme_account.json";

/// Marks a request that arrived over one of our TLS listeners (this one, or
/// the static `api.tls` one), so the `https_redirect` layer of the shared
/// router never redirects it to itself (#448 review).
#[derive(Debug, Clone, Copy)]
pub struct OverTls;

/// What `GET /api/v1/status` says about it, `None` while it is disabled.
#[derive(Debug, Default)]
pub struct HttpsState(Mutex<Option<TlsStatus>>);

impl HttpsState {
    pub fn tell(&self, port: u16, https: Https) {
        let mut told = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        *told = Some(TlsStatus {
            domain: https.name,
            port,
            not_after: https.until,
            days_left: None,
            problem: https.error,
        });
    }

    pub fn snapshot(&self) -> Option<TlsStatus> {
        self.snapshot_at(seconds())
    }

    /// `now` is in seconds since 1970.
    fn snapshot_at(&self, now: i64) -> Option<TlsStatus> {
        let told = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mut status = told.clone()?;
        let until = status.not_after.and_then(|end| i64::try_from(end).ok());
        status.days_left = until.map(|end| (end - now).div_euclid(86_400));
        Some(status)
    }
}

fn seconds() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    i64::try_from(since.unwrap_or_default().as_secs()).unwrap_or(i64::MAX)
}

/// The HTTPS address: `api.bind`'s address (the same interfaces as :8910)
/// on `api.https_port`.
fn address(api: &ApiConfig) -> SocketAddr {
    let ip = api
        .bind
        .parse::<IpAddr>()
        .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    SocketAddr::new(ip, api.https_port)
}

/// Serves `app` under `api.acme.hostname` when `api.acme.enabled`, until the
/// process ends. A name that cannot have a certificate is a `problem` in the
/// status and nothing is bound; :8910 is never affected. Inside a tokio
/// runtime.
pub fn start(api: &ApiConfig, config_dir: &Path, app: Router, state: &Arc<HttpsState>) {
    let acme = &api.acme;
    if !acme.enabled {
        return;
    }
    let name = acme.hostname.as_deref().unwrap_or_default().trim();
    let port = api.https_port;
    if !wstack_https::is_public(name) {
        let problem = format!("api.acme.hostname is not a public name: {name:?}");
        warn!("HTTPS (#448) is off: {problem}; http on api.port keeps working");
        let error = Some(problem);
        let name = name.to_string();
        state.tell(
            port,
            Https {
                name,
                error,
                until: None,
            },
        );
        return;
    }
    // An absolute path stays what it is.
    let token_file = config_dir.join(&acme.token_file);
    let folder = config_dir.join(FOLDER);
    let store = Store::new(&folder).token_in(&token_file);
    carry_over(&store, &folder, name);
    let site = Site {
        name: name.to_string(),
        address: address(api),
        app: "restreamer".to_string(),
        no_token: format!("no Cloudflare token file at {}", token_file.display()),
    };
    let app = app.layer(axum::Extension(OverTls));
    let state = Arc::clone(state);
    tokio::spawn(async move {
        wstack_https::serve(site, store, app, move |https| state.tell(port, https)).await
    });
}

/// Puts the certificate of 0.29 into `store`, once, so that the update asks
/// for no new one. What it cannot use stays where it is, and a new one is
/// asked for.
fn carry_over(store: &Store, folder: &Path, name: &str) {
    if !matches!(store.certificate(name), Ok(None)) {
        return;
    }
    let (chain, key) = (folder.join(OLD_CHAIN), folder.join(OLD_KEY));
    if !chain.exists() && !key.exists() {
        return;
    }
    let read =
        |file: &Path| std::fs::read_to_string(file).map_err(|e| format!("{}: {e}", file.display()));
    let carried = read(&chain)
        .and_then(|chain| Ok(format!("{chain}\n{}", read(&key)?)))
        .and_then(|pem| Certificate::read(pem, name))
        .and_then(|certificate| store.keep_certificate(&certificate));
    if let Err(why) = carried {
        warn!("HTTPS: the certificate of the version before is not used: {why}");
        return;
    }
    info!(name, "HTTPS: the certificate of the version before is kept");
    // The key is in the store now and must not lie beside it.
    for file in [chain, key, folder.join(OLD_ACCOUNT)] {
        if let Err(e) = std::fs::remove_file(&file) {
            warn!(file = %file.display(), "HTTPS: an old file is not removed: {e}");
        }
    }
}

#[cfg(test)]
#[path = "https_tests.rs"]
mod tests;
