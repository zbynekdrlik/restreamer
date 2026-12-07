//! The dashboard's certificate (#448, ported from fohmixer `tls.rs`, #17):
//! its store in `api.acme.cert_dir`, what it covers and until when, the TLS
//! configuration the HTTPS listener serves it with, and when it is due for
//! renewal.
//!
//! `<cert_dir>/cert.pem` holds the chain (the certificate first) and
//! `<cert_dir>/key.pem` its private key (owner-only on Unix). The ACME client
//! writes both (`client.rs`); a certificate put there by hand is served the
//! same way.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::sign::CertifiedKey;

/// The chain file.
pub const CERT_FILE: &str = "cert.pem";
/// The private key file.
pub const KEY_FILE: &str = "key.pem";
/// A certificate is renewed when it has less than this left: 30 days.
pub const RENEW_BEFORE_SECS: i64 = 30 * 24 * 60 * 60;

/// Now, as Unix seconds.
pub fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// What a certificate covers and until when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertInfo {
    /// Its DNS names (subject alternative names).
    pub names: Vec<String>,
    /// Its end of validity (Unix seconds).
    pub not_after: i64,
}

impl CertInfo {
    /// Whether it names `name` (exactly; DNS names compare without case).
    pub fn covers(&self, name: &str) -> bool {
        self.names.iter().any(|n| n.eq_ignore_ascii_case(name))
    }

    /// Whole days left at `now` (negative once expired).
    pub fn days_left(&self, now: i64) -> i64 {
        (self.not_after - now).div_euclid(24 * 60 * 60)
    }

    /// Whether it is due for renewal at `now`: less than 30 days left.
    pub fn renewal_due(&self, now: i64) -> bool {
        self.not_after - now < RENEW_BEFORE_SECS
    }
}

/// A chain and its key, as PEM text, and what the certificate covers.
#[derive(Clone, PartialEq, Eq)]
pub struct Pem {
    pub chain: String,
    pub key: String,
    pub info: CertInfo,
}

impl std::fmt::Debug for Pem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pem")
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

/// The chain's certificates, in order.
fn chain_ders(chain: &str) -> Result<Vec<CertificateDer<'static>>, String> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(chain.as_bytes())
        .collect::<Result<_, _>>()
        .map_err(|e| format!("the chain does not parse: {e}"))?;
    if certs.is_empty() {
        return Err("the chain holds no certificate".to_string());
    }
    Ok(certs)
}

/// What the chain's first certificate covers and until when.
pub fn cert_info(chain: &str) -> Result<CertInfo, String> {
    let certs = chain_ders(chain)?;
    let (_, cert) = x509_parser::parse_x509_certificate(&certs[0])
        .map_err(|e| format!("the certificate does not parse: {e}"))?;
    let names = cert
        .subject_alternative_name()
        .map_err(|e| format!("the certificate's names do not parse: {e}"))?
        .map(|san| {
            san.value
                .general_names
                .iter()
                .filter_map(|name| match name {
                    x509_parser::extensions::GeneralName::DNSName(dns) => Some(dns.to_string()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(CertInfo {
        names,
        not_after: cert.validity().not_after.timestamp(),
    })
}

/// `chain` and `key` as rustls serves them, on ring: a key that is not the
/// certificate's is an error.
pub fn certified_key(chain: &str, key: &str) -> Result<Arc<CertifiedKey>, String> {
    let certs = chain_ders(chain)?;
    let key = PrivateKeyDer::from_pem_slice(key.as_bytes())
        .map_err(|e| format!("the private key does not parse: {e}"))?;
    CertifiedKey::from_der(certs, key, &rustls::crypto::ring::default_provider())
        .map(Arc::new)
        .map_err(|e| format!("the certificate and the key do not go together: {e}"))
}

/// The HTTPS listener's TLS configuration for `key`: rustls on ring, TLS 1.2
/// and 1.3, HTTP/1.1 (the WebSocket upgrade included).
pub fn server_config(key: Arc<CertifiedKey>) -> Result<Arc<rustls::ServerConfig>, String> {
    let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| format!("TLS versions: {e}"))?
    .with_no_client_auth()
    .with_cert_resolver(Arc::new(OneCert(key)));
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

/// The one certificate, for every client: any SNI and none (an IP typed in
/// the address bar sends none; rustls's SNI resolver would refuse it).
#[derive(Debug)]
struct OneCert(Arc<CertifiedKey>);

impl rustls::server::ResolvesServerCert for OneCert {
    fn resolve(&self, _hello: rustls::server::ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&self.0))
    }
}

/// A checked chain and key: they parse, go together, and cover `name`.
pub fn checked(chain: String, key: String, name: &str) -> Result<Pem, String> {
    certified_key(&chain, &key)?;
    let info = cert_info(&chain)?;
    if !info.covers(name) {
        return Err(format!(
            "the certificate names {:?}, not {name}",
            info.names
        ));
    }
    Ok(Pem { chain, key, info })
}

/// What is stored for the name.
#[derive(Debug)]
pub enum Stored {
    /// A usable pair for the name.
    Serve(Box<Pem>),
    /// Nothing stored.
    Missing,
    /// Files that cannot be read or used (logged; a new one is obtained).
    Unusable(String),
}

/// The certificate store in `dir`.
#[derive(Debug, Clone)]
pub struct CertStore {
    dir: PathBuf,
}

impl CertStore {
    /// The store in `dir`.
    pub fn new(dir: &Path) -> Self {
        Self {
            dir: dir.to_path_buf(),
        }
    }

    /// The store's folder.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The chain file's path.
    pub fn cert_path(&self) -> PathBuf {
        self.dir.join(CERT_FILE)
    }

    /// The key file's path.
    pub fn key_path(&self) -> PathBuf {
        self.dir.join(KEY_FILE)
    }

    /// The stored chain and key for `name`: `Ok(None)` when there is none,
    /// an inner error when the files do not parse, do not go together or do
    /// not cover `name`.
    pub fn load(&self, name: &str) -> io::Result<Option<Result<Pem, String>>> {
        let read = |path: PathBuf| match std::fs::read_to_string(&path) {
            Ok(text) => Ok(Some(text)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        };
        match (read(self.cert_path())?, read(self.key_path())?) {
            (Some(chain), Some(key)) => Ok(Some(checked(chain, key, name))),
            _ => Ok(None),
        }
    }

    /// What is stored for `name`, any problem folded into [`Stored`].
    pub fn stored(&self, name: &str) -> Stored {
        match self.load(name) {
            Ok(Some(Ok(pem))) => Stored::Serve(Box::new(pem)),
            Ok(None) => Stored::Missing,
            Ok(Some(Err(why))) => Stored::Unusable(why),
            Err(e) => Stored::Unusable(format!("reading {}: {e}", self.dir.display())),
        }
    }

    /// Stores a checked chain and key: the key first, then the chain, each
    /// replaced whole (a crash leaves the old pair or a pair `load` refuses,
    /// never half a file).
    pub fn save(&self, pem: &Pem) -> io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        write_replace(&self.key_path(), pem.key.as_bytes(), true)?;
        write_replace(&self.cert_path(), pem.chain.as_bytes(), false)
    }
}

/// Writes `bytes` to a sibling temp file and renames it over `path`; a
/// `private` file is created owner-only on Unix.
pub fn write_replace(path: &Path, bytes: &[u8], private: bool) -> io::Result<()> {
    use std::io::Write as _;
    let tmp = path.with_extension("tmp");
    let _ = std::fs::remove_file(&tmp);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    if private {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    #[cfg(not(unix))]
    let _ = private;
    let mut file = options.open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)
}

#[cfg(test)]
#[path = "cert_tests.rs"]
mod tests;
