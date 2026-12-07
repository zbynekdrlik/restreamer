//! Test certificates (#448, from fohmixer `tls.rs` `test_certs`): a test CA,
//! leaf certificates it signs, and a TLS client that trusts only it.

use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};

/// A test CA.
pub struct TestCa {
    pub pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl TestCa {
    #[allow(clippy::new_without_default)] // test support: a new CA each time
    pub fn new() -> Self {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, "restreamer test CA");
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        Self {
            pem: cert.pem(),
            issuer: Issuer::new(params, key),
        }
    }

    /// A leaf for `names` valid from `not_before` to `not_after` (Unix
    /// seconds): its chain PEM and its key PEM.
    pub fn leaf(&self, names: &[&str], not_before: i64, not_after: i64) -> (String, String) {
        let mut params =
            CertificateParams::new(names.iter().map(|n| n.to_string()).collect::<Vec<_>>())
                .unwrap();
        params.not_before = time::OffsetDateTime::from_unix_timestamp(not_before).unwrap();
        params.not_after = time::OffsetDateTime::from_unix_timestamp(not_after).unwrap();
        let key = KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        (cert.pem(), key.serialize_pem())
    }

    /// A checked [`super::cert::Pem`] for `name`, `days` days left.
    pub fn pem(&self, name: &str, days: i64) -> super::cert::Pem {
        let now = super::cert::now_secs();
        let (chain, key) = self.leaf(&[name], now - 3600, now + days * 86_400);
        super::cert::checked(chain, key, name).unwrap()
    }

    /// Signs a CSR (DER) as a CA would: the certificate's PEM when the CSR
    /// is well formed and asks for exactly `name`.
    pub fn sign_csr(&self, der: &[u8], name: &str) -> Result<String, String> {
        let csr = rcgen::CertificateSigningRequestParams::from_der(&der.into())
            .map_err(|e| format!("bad CSR: {e}"))?;
        let names: Vec<String> = csr
            .params
            .subject_alt_names
            .iter()
            .map(|san| match san {
                rcgen::SanType::DnsName(dns) => dns.as_str().to_string(),
                other => format!("{other:?}"),
            })
            .collect();
        if names != [name] {
            return Err(format!("the CSR asks for {names:?}, not {name}"));
        }
        let cert = csr.signed_by(&self.issuer).map_err(|e| e.to_string())?;
        Ok(cert.pem())
    }
}

/// A TLS connection to `addr` for `name` (sent as SNI when `sni`) that
/// trusts only the CA `ca_pem`, once its handshake is done.
pub async fn connect(
    addr: std::net::SocketAddr,
    name: &str,
    ca_pem: &str,
    sni: bool,
) -> Result<tokio_rustls::client::TlsStream<tokio::net::TcpStream>, String> {
    use rustls::pki_types::pem::PemObject as _;
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from_pem_slice(ca_pem.as_bytes()).unwrap())
        .unwrap();
    let mut config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    config.enable_sni = sni;
    let server = rustls::pki_types::ServerName::try_from(name.to_string()).unwrap();
    // Bounded: a listener that is bound but never serves (the socket listens,
    // nobody accepts) would hold the handshake forever. A mutant that skips
    // the server start must fail the test, not time the mutation run out.
    let connect = async {
        let tcp = tokio::net::TcpStream::connect(addr)
            .await
            .map_err(|e| e.to_string())?;
        tokio_rustls::TlsConnector::from(std::sync::Arc::new(config))
            .connect(server, tcp)
            .await
            .map_err(|e| e.to_string())
    };
    tokio::time::timeout(HANDSHAKE_BOUND, connect)
        .await
        .map_err(|_| format!("no TLS handshake with {addr} within {HANDSHAKE_BOUND:?}"))?
}

/// How long [`connect`] waits for the TCP connect plus the TLS handshake.
pub const HANDSHAKE_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

/// A handshake with `addr` for `name` trusting only `ca_pem`: what the
/// served certificate covers and until when, or why the handshake failed.
pub async fn handshake(
    addr: std::net::SocketAddr,
    name: &str,
    ca_pem: &str,
) -> Result<super::cert::CertInfo, String> {
    let stream = connect(addr, name, ca_pem, true).await?;
    let leaf = stream.get_ref().1.peer_certificates().unwrap()[0].clone();
    let pem = format!(
        "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &leaf)
    );
    super::cert::cert_info(&pem)
}

/// A plain HTTP/1.1 GET of `path` over a TLS connection to `addr` for
/// `name`: the response's status line and body.
pub async fn https_get(
    addr: std::net::SocketAddr,
    name: &str,
    ca_pem: &str,
    path: &str,
) -> Result<(String, String), String> {
    https_get_with(addr, name, ca_pem, path, &[]).await
}

/// [`https_get`] with extra request headers.
pub async fn https_get_with(
    addr: std::net::SocketAddr,
    name: &str,
    ca_pem: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Result<(String, String), String> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut stream = connect(addr, name, ca_pem, true).await?;
    let extra: String = headers
        .iter()
        .map(|(k, v)| format!("{k}: {v}\r\n"))
        .collect();
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: {name}\r\n{extra}Connection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    let mut response = Vec::new();
    // `Connection: close`: the server ends the stream; bounded all the same.
    let _ = tokio::time::timeout(HANDSHAKE_BOUND, stream.read_to_end(&mut response)).await;
    let text = String::from_utf8_lossy(&response).to_string();
    let status = text.lines().next().unwrap_or("").to_string();
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    Ok((status, body))
}
