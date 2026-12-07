//! The dashboard's HTTPS listener (#448, ported from fohmixer `https.rs`,
//! #17): bound at the start next to the plain-HTTP one on :8910, serving
//! the SAME router from the first certificate on (the stored one at the
//! start, else the first the ACME client gets), a renewed certificate
//! swapped in without a restart.

use std::io;
use std::net::SocketAddr;
use std::sync::{Mutex, PoisonError};

use axum::Router;
use axum_server::Handle;
use axum_server::tls_rustls::RustlsConfig;
use tokio::task::JoinHandle;

use super::cert::Pem;

/// Marks a request that arrived over one of our TLS listeners (this one, or
/// the static `api.tls` one), so the `https_redirect` layer of the shared
/// router never redirects it to itself (#448 review).
#[derive(Debug, Clone, Copy)]
pub struct OverTls;

/// The listener: bound, serving once it has a certificate.
pub struct Https {
    addr: SocketAddr,
    app: Router,
    /// The bound socket until the first certificate starts the server.
    unused: Mutex<Option<std::net::TcpListener>>,
    /// `None` until the first certificate.
    config: Mutex<Option<RustlsConfig>>,
    handle: Handle,
    task: Mutex<Option<JoinHandle<io::Result<()>>>>,
}

impl Https {
    /// Binds `addr` (port 0: any) for `app`. A taken port or a missing
    /// permission (:443 for a normal user) is the error.
    pub fn bind(addr: SocketAddr, app: Router) -> io::Result<Self> {
        let listener = std::net::TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            addr: listener.local_addr()?,
            app,
            unused: Mutex::new(Some(listener)),
            config: Mutex::new(None),
            handle: Handle::new(),
            task: Mutex::new(None),
        })
    }

    /// The bound address.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Whether it serves (it has a certificate).
    pub fn serving(&self) -> bool {
        lock(&self.config).is_some()
    }

    /// Serves `pem`. A pair that does not go together is refused and
    /// changes nothing. The first certificate starts the server on the
    /// bound socket; a later one is swapped in for new connections. Inside
    /// a tokio runtime.
    pub fn set_cert(&self, pem: &Pem) -> Result<(), String> {
        let key = super::cert::certified_key(&pem.chain, &pem.key)?;
        let server_config = super::cert::server_config(key)?;
        let mut config = lock(&self.config);
        if let Some(current) = config.as_ref() {
            current.reload_from_config(server_config);
            tracing::info!(addr = %self.addr, not_after = pem.info.not_after, "HTTPS certificate replaced");
            return Ok(());
        }
        let Some(listener) = lock(&self.unused).take() else {
            return Err("starting the HTTPS listener: it was stopped".to_string());
        };
        let rustls = RustlsConfig::from_config(server_config);
        // ConnectInfo<SocketAddr>, as on :8910: the access gate classifies
        // the peer from it (#273; without it every peer counts as loopback).
        let server = axum_server::from_tcp_rustls(listener, rustls.clone())
            .handle(self.handle.clone())
            .serve(
                self.app
                    .clone()
                    .layer(axum::Extension(OverTls))
                    .into_make_service_with_connect_info::<SocketAddr>(),
            );
        *lock(&self.task) = Some(tokio::spawn(server));
        *config = Some(rustls);
        tracing::info!(addr = %self.addr, not_after = pem.info.not_after, "HTTPS server listening");
        Ok(())
    }

    /// The stop: the socket closes at once, open requests get `drain`.
    pub fn stop(&self, drain: std::time::Duration) {
        drop(lock(&self.unused).take());
        self.handle.graceful_shutdown(Some(drain));
    }

    /// Waits up to `bound` for the server to end after [`Https::stop`];
    /// whether it ended (true when it never served).
    pub async fn stopped(&self, bound: std::time::Duration) -> bool {
        let Some(mut task) = lock(&self.task).take() else {
            return true;
        };
        match tokio::time::timeout(bound, &mut task).await {
            Ok(Ok(Ok(()))) => true,
            Ok(Ok(Err(e))) => {
                tracing::error!(error = %e, "the HTTPS server failed");
                true
            }
            Ok(Err(e)) => {
                tracing::error!(error = %e, "the HTTPS server task failed");
                true
            }
            Err(_) => {
                *lock(&self.task) = Some(task);
                false
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[path = "https_tests.rs"]
mod tests;
