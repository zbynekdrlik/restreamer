//! The certificate of `api.acme.hostname` from an ACME CA (#448, ported
//! from fohmixer `acme.rs`, #17): Let's Encrypt by DNS-01 through the
//! Cloudflare DNS API, in the process itself.
//!
//! [`keep`] runs for the process's life: a stored certificate with 30 days
//! or more left is kept (checked every [`CHECK_EVERY`], 12 h); otherwise one
//! attempt orders a new one, writes the challenge record, lets it reach
//! Cloudflare's name servers (`propagation_s`), answers the challenge,
//! removes the record (always, also after a failure), stores the
//! certificate and its key and swaps them into the HTTPS listener. A failed
//! attempt is logged with its reason, shown in `/api/v1/status`, and retried
//! after [`retry_delay`] (1 min doubling to 6 h); the old certificate keeps
//! being served meanwhile.
//!
//! The ACME account's key is `<cert_dir>/acme_account.json` (owner-only);
//! the Cloudflare token is read from `api.acme.token_file` at each attempt
//! and never logged.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use instant_acme::{
    Account, AccountBuilder, AccountCredentials, AuthorizationStatus, ChallengeType, Identifier,
    NewAccount, NewOrder, Order, OrderStatus, RetryPolicy,
};
use serde::{Deserialize, Serialize};

use super::cert::{CertStore, Pem, Stored};
use super::cloudflare::{CfToken, Dns};
use super::https::Https;
use super::state::TlsState;

/// How often a kept certificate is looked at again.
pub const CHECK_EVERY: Duration = Duration::from_secs(12 * 60 * 60);
/// The wait after a first failed attempt.
pub const FIRST_RETRY: Duration = Duration::from_secs(60);
/// The longest wait between two failed attempts.
pub const MAX_RETRY: Duration = Duration::from_secs(6 * 60 * 60);
/// How long the CA's checks (the DNS record's, then the certificate's) are
/// each polled.
pub const CA_CHECK: Duration = Duration::from_secs(120);
/// The longest one attempt may take: far beyond a slow one that works (the
/// propagation wait, the two [`CA_CHECK`]s and a few Cloudflare calls). A CA
/// that never answers (instant-acme's requests have no time limit of their
/// own) ends the attempt there.
pub const ATTEMPT_LIMIT: Duration = Duration::from_secs(30 * 60);
/// The account file in the certificate folder.
pub const ACCOUNT_FILE: &str = "acme_account.json";

/// The wait before the next attempt after `failures` failed ones in a row:
/// [`FIRST_RETRY`] doubling, at most [`MAX_RETRY`].
pub fn retry_delay(failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(16);
    FIRST_RETRY.saturating_mul(1 << doublings).min(MAX_RETRY)
}

/// What the keeper does with the stored certificate at `now`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plan {
    /// It has 30 days or more: keep it.
    Keep,
    /// None, unusable or due: get a new one.
    Obtain,
}

/// The plan for `stored` at `now`.
pub fn plan(stored: &Stored, now: i64) -> Plan {
    match stored {
        Stored::Serve(pem) if !pem.info.renewal_due(now) => Plan::Keep,
        _ => Plan::Obtain,
    }
}

/// Why an attempt cut off at `limit` failed.
fn cut_off(limit: Duration) -> String {
    format!("the attempt did not end within {limit:?}")
}

/// The account on disk: the directory it belongs to and its credentials.
#[derive(Serialize, Deserialize)]
struct StoredAccount {
    directory: String,
    credentials: AccountCredentials,
}

/// The stored account when it belongs to `directory`. A file that does not
/// parse is logged ([`parse_problem`]) and replaced by a new account.
fn stored_account(bytes: &[u8], directory: &str) -> Option<StoredAccount> {
    match serde_json::from_slice::<StoredAccount>(bytes) {
        Ok(account) => (account.directory == directory).then_some(account),
        Err(e) => {
            let problem = parse_problem(&e);
            tracing::warn!("ACME: the stored account does not parse ({problem}); making a new one");
            None
        }
    }
}

/// What is logged of a stored account that does not parse: the kind and
/// place of the error, never serde's text (it can quote a value: the key).
fn parse_problem(e: &serde_json::Error) -> String {
    format!(
        "{:?} error at line {} column {}",
        e.classify(),
        e.line(),
        e.column()
    )
}

/// The ACME client of the name.
pub struct Acme {
    pub name: String,
    pub cfg: rs_core::config::AcmeConfig,
    /// The certificate folder (resolved `cert_dir`).
    pub dir: PathBuf,
    /// The Cloudflare token file (resolved `token_file`).
    pub token_file: PathBuf,
    /// The Cloudflare API ([`super::cloudflare::API`]; a double in tests).
    pub cloudflare_api: String,
    pub http: reqwest::Client,
    /// How long the CA's checks are polled.
    pub retry: RetryPolicy,
    /// Where an attempt is cut off ([`ATTEMPT_LIMIT`]; shorter in tests).
    pub attempt_limit: Duration,
}

impl Acme {
    /// The client of `name` with `cfg`, the real Cloudflare API.
    pub fn new(
        name: &str,
        cfg: &rs_core::config::AcmeConfig,
        dir: PathBuf,
        token_file: PathBuf,
    ) -> Self {
        Self {
            name: name.to_string(),
            cfg: cfg.clone(),
            dir,
            token_file,
            cloudflare_api: super::cloudflare::API.to_string(),
            http: reqwest::Client::new(),
            retry: RetryPolicy::new().timeout(CA_CHECK),
            attempt_limit: ATTEMPT_LIMIT,
        }
    }

    fn account_path(&self) -> PathBuf {
        self.dir.join(ACCOUNT_FILE)
    }

    /// The HTTP client for the CA: the verified HTTPS default, plain http
    /// only for a loopback directory (a test double).
    fn builder(&self) -> Result<AccountBuilder, String> {
        // instant-acme's client takes the process-level rustls provider. Both
        // ring and aws-lc-rs are compiled in (aws-lc-rs through rust-s3,
        // #207), so rustls cannot pick one by itself and would panic: ring,
        // as everywhere else here (an Err = one is already installed).
        let _ = rustls::crypto::ring::default_provider().install_default();
        if self.cfg.directory.starts_with("http://127.0.0.1:") {
            let plain =
                hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                    .build_http::<instant_acme::BodyWrapper<bytes::Bytes>>();
            return Ok(Account::builder_with_http(Box::new(plain)));
        }
        Account::builder().map_err(|e| format!("the ACME HTTP client: {e}"))
    }

    /// The account: the stored one of this directory, else a new one
    /// (stored at once).
    async fn account(&self) -> Result<Account, String> {
        let path = self.account_path();
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(format!("reading the ACME account {}: {e}", path.display())),
        };
        if let Some(account) = bytes.and_then(|b| stored_account(&b, &self.cfg.directory)) {
            return self
                .builder()?
                .from_credentials(account.credentials)
                .await
                .map_err(|e| format!("the ACME account: {e}"));
        }
        let contact = self
            .cfg
            .email
            .as_ref()
            .map(|email| format!("mailto:{email}"));
        let contacts: Vec<&str> = contact.iter().map(String::as_str).collect();
        let (account, credentials) = self
            .builder()?
            .create(
                &NewAccount {
                    contact: &contacts,
                    terms_of_service_agreed: true,
                    only_return_existing: false,
                },
                self.cfg.directory.clone(),
                None,
            )
            .await
            .map_err(|e| format!("creating the ACME account: {e}"))?;
        let record = StoredAccount {
            directory: self.cfg.directory.clone(),
            credentials,
        };
        let json = serde_json::to_vec(&record).map_err(|e| format!("the ACME account: {e}"))?;
        std::fs::create_dir_all(&self.dir)
            .and_then(|()| super::cert::write_replace(&path, &json, true))
            .map_err(|e| format!("storing the ACME account {}: {e}", path.display()))?;
        tracing::info!(directory = %self.cfg.directory, "ACME: created an account");
        Ok(account)
    }

    /// Writes the DNS-01 record of every pending authorization and answers
    /// its challenge; the record ids go to `records` as they are made.
    async fn authorize(
        &self,
        order: &mut Order,
        dns: &Dns<'_>,
        zone: &str,
        records: &mut Vec<String>,
    ) -> Result<(), String> {
        let mut authorizations = order.authorizations();
        while let Some(next) = authorizations.next().await {
            let mut authz = next.map_err(|e| format!("ACME authorization: {e}"))?;
            match authz.status {
                AuthorizationStatus::Pending => {}
                AuthorizationStatus::Valid => continue,
                other => return Err(format!("ACME authorization is {other:?}")),
            }
            let mut challenge = authz
                .challenge(ChallengeType::Dns01)
                .ok_or("the CA offers no DNS-01 challenge")?;
            let fqdn = format!("_acme-challenge.{}", challenge.identifier());
            let value = challenge.key_authorization().dns_value();
            records.push(dns.add_txt(zone, &fqdn, &value).await?);
            tracing::info!(record = %fqdn, wait_s = self.cfg.propagation_s, "ACME: challenge record written");
            tokio::time::sleep(Duration::from_secs(self.cfg.propagation_s)).await;
            challenge
                .set_ready()
                .await
                .map_err(|e| format!("ACME challenge: {e}"))?;
        }
        let status = order
            .poll_ready(&self.retry)
            .await
            .map_err(|e| format!("ACME check of the DNS record: {e}"))?;
        if status == OrderStatus::Ready {
            Ok(())
        } else {
            Err(format!(
                "the CA did not accept the DNS record (order {status:?})"
            ))
        }
    }

    /// One attempt: a new certificate for the name, checked.
    pub async fn issue(&self) -> Result<Pem, String> {
        let token = CfToken::load(&self.token_file)?;
        let dns = Dns::new(&self.http, &self.cloudflare_api, &token);
        let zone = dns.zone_id(&self.name).await?;
        let fqdn = format!("_acme-challenge.{}", self.name);
        // A record an interrupted attempt left behind.
        for id in dns.txt_records(&zone, &fqdn).await? {
            dns.delete(&zone, &id).await?;
        }
        let account = self.account().await?;
        let mut order = account
            .new_order(&NewOrder::new(&[Identifier::Dns(self.name.clone())]))
            .await
            .map_err(|e| format!("ACME order: {e}"))?;
        let mut records = Vec::new();
        let authorized = self.authorize(&mut order, &dns, &zone, &mut records).await;
        for id in &records {
            if let Err(why) = dns.delete(&zone, id).await {
                tracing::warn!(record = %id, "ACME: the challenge record stays: {why}");
            }
        }
        authorized?;
        let key = order
            .finalize()
            .await
            .map_err(|e| format!("ACME finalize: {e}"))?;
        let chain = order
            .poll_certificate(&self.retry)
            .await
            .map_err(|e| format!("ACME certificate: {e}"))?;
        super::cert::checked(chain, key, &self.name)
    }

    /// A new certificate, stored and served.
    async fn obtain(
        &self,
        store: &CertStore,
        https: &Https,
        state: &TlsState,
    ) -> Result<Pem, String> {
        let pem = self.issue().await?;
        store
            .save(&pem)
            .map_err(|e| format!("storing the certificate: {e}"))?;
        https.set_cert(&pem)?;
        state.served(&pem.info);
        Ok(pem)
    }

    /// One attempt that stores and serves what it gets, cut off at the
    /// limit: `Err(the wait before the next one)` when it fails. The served
    /// certificate is left alone on failure.
    pub async fn renew(
        &self,
        store: &CertStore,
        https: &Https,
        state: &TlsState,
    ) -> Result<(), Duration> {
        tracing::info!(name = %self.name, directory = %self.cfg.directory, "ACME: getting a certificate");
        state.attempt(super::cert::now_secs());
        // Only `issue` awaits, so a cut-off attempt has stored and served
        // nothing; a challenge record it leaves goes at the next attempt.
        let attempt = tokio::time::timeout(self.attempt_limit, self.obtain(store, https, state));
        match attempt
            .await
            .unwrap_or_else(|_| Err(cut_off(self.attempt_limit)))
        {
            Ok(pem) => {
                state.attempt_ok(super::cert::now_secs());
                tracing::info!(name = %self.name, not_after = pem.info.not_after, "ACME: new certificate served");
                Ok(())
            }
            Err(why) => {
                let (failures, _) = state.attempt_failed(&why);
                let wait = retry_delay(failures);
                tracing::warn!(
                    name = %self.name,
                    failures,
                    retry_s = wait.as_secs(),
                    "ACME: no certificate, the served one stays: {why}"
                );
                Err(wait)
            }
        }
    }

    /// The wait before the next look at the stored certificate: one pass of
    /// [`keep`].
    pub async fn step(&self, store: &CertStore, https: &Https, state: &TlsState) -> Duration {
        match plan(&store.stored(&self.name), super::cert::now_secs()) {
            Plan::Keep => CHECK_EVERY,
            Plan::Obtain => match self.renew(store, https, state).await {
                Ok(()) => CHECK_EVERY,
                Err(wait) => wait,
            },
        }
    }
}

/// Keeps the name's certificate for the process's life (see the module doc).
pub async fn keep(acme: Acme, https: Arc<Https>, state: Arc<TlsState>) {
    let store = CertStore::new(&acme.dir);
    loop {
        let wait = acme.step(&store, &https, &state).await;
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
#[path = "double.rs"]
pub(crate) mod double;

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
