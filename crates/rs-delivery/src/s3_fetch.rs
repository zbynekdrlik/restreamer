/// S3 chunk fetcher for sequential chunk retrieval.
use crate::api::S3Config;
use s3::Bucket;
use s3::Region;
use s3::creds::Credentials;
use s3::error::S3Error;
use std::net::SocketAddr;
use std::time::Duration;
use thiserror::Error;

/// Bound for one S3 request. Without a client-side bound a wedged/blackhole
/// GET hangs on the reqwest client until the OS TCP timeout (minutes),
/// holding a `max_concurrent` fetch semaphore permit, which starves #252
/// recovery fetches and blocks the #276 live-edge hot path.
///
/// For the chunk GET it is an IDLE bound (connect, and every body read): a
/// body that keeps flowing completes however slow it is, a connection that
/// sends nothing for this long fails into the retry. It used to be a TOTAL
/// 20 s request timeout, which cut slow-but-flowing 4.8 MB bodies every 20 s
/// and restarted them from byte 0 (#432: chunk 145 lost for ~2 min, the
/// YouTube output froze 48 s). HEAD has no body, so its total bound stays.
const S3_REQUEST_TIMEOUT_SECS: u64 = 20;

/// Idle bound of the chunk GET (connect, and every body read). A healthy
/// 4.8 MB read never goes 5 s without a byte; a slow-but-flowing body still
/// completes (#432). It was the 20 s request bound until #459: on 10.12. every
/// GET of a fresh chunk idled after its headers, so 3 attempts x 20 s froze
/// every output for ~60 s.
const S3_GET_IDLE_SECS: u64 = 5;

/// #459: when the chunk GET has not completed after this long, a second GET
/// of the same presigned URL starts on a fresh (unpooled) connection and the
/// first complete answer wins. A healthy GET ends well inside it, so a
/// healthy link sends one request per chunk.
const S3_GET_HEDGE_AFTER_MS: u64 = 2_000;

/// Lifetime of the presigned URL of one chunk GET. The request starts at
/// once; this only has to outlive the connect.
const PRESIGN_EXPIRY_SECS: u32 = 300;

/// Backstop for one chunk GET as a whole: a peer that trickles a byte just
/// inside every idle bound must not hold a fetch permit forever. Far above
/// any real 4.8 MB read, and equal to the presign lifetime.
const S3_GET_MAX_SECS: u64 = PRESIGN_EXPIRY_SECS as u64;

/// The whole `source()` chain of an error, so a body cut reads "error
/// decoding response body: operation timed out" instead of only its head.
fn error_chain(e: &(dyn std::error::Error + 'static)) -> String {
    let mut msg = e.to_string();
    let mut cur = e.source();
    while let Some(src) = cur {
        msg.push_str(": ");
        msg.push_str(&src.to_string());
        cur = src.source();
    }
    msg
}

/// An S3 error that means "the object does not exist". Only the typed HTTP
/// status counts: without rust-s3's `fail-on-err` feature a 404 arrives as an
/// `Ok` response with status 404 (handled by the callers); with it, as
/// `HttpFailWithBody(404, _)`. Never the error TEXT: reqwest's message carries
/// the URL, so a timeout on chunk 404 or 1404 used to read as a clean 404,
/// i.e. genuine exhaustion and a false rescue on the VPS (#383).
fn is_not_found(e: &S3Error) -> bool {
    matches!(e, S3Error::HttpFailWithBody(404, _))
}

/// The answer for a failed S3 call: absent for a typed 404, else a fetch
/// error (it then goes into the caller's retry). Its own function so the
/// typed-404 branch is unit-testable: our rust-s3 build never produces it.
fn absent_or_fetch_error<T>(e: S3Error) -> Result<Option<T>, S3FetchError> {
    if is_not_found(&e) {
        Ok(None)
    } else {
        Err(S3FetchError::Fetch(e.to_string()))
    }
}

/// How long the error path waits for the DNS answer it lists (#459). The
/// fetch has already failed; this only bounds how long its error is delayed.
const DNS_NOTE_TIMEOUT_SECS: u64 = 2;

/// How long one DNS answer is reused for the notes (#459). The lookup runs
/// while the failed fetch still holds its GET permit, so an outage pays it
/// at most once per this period, not on every failed attempt.
const DNS_NOTE_TTL: Duration = Duration::from_secs(30);

/// The DNS answer for the notes.
type DnsAnswer = Result<Vec<SocketAddr>, String>;

/// Whether a DNS answer of this age may still be reused.
fn dns_note_is_fresh(age: Duration) -> bool {
    age < DNS_NOTE_TTL
}

/// `ipv4` or `ipv6` (#459: pins a family that black-holes object storage).
fn family(addr: &SocketAddr) -> &'static str {
    if addr.is_ipv4() { "ipv4" } else { "ipv6" }
}

/// The note of a GET attempt that had a connection: `[peer <ip:port> ipv4]`.
fn peer_note(peer: Option<SocketAddr>) -> String {
    match peer {
        Some(addr) => format!(" [peer {addr} {}]", family(&addr)),
        None => " [peer unknown]".to_string(),
    }
}

/// The note of a GET attempt that got no response: whether the connect
/// failed, and what the endpoint resolves to (`dns` = that lookup). Without a
/// connect failure the attempt may well have had a connection (a send or a
/// header timeout); reqwest does not say which, so the peer is "unknown".
fn no_peer_note(connect_failed: bool, dns: DnsAnswer) -> String {
    let what = if connect_failed {
        "none: connect failed"
    } else {
        "unknown: no response"
    };
    let answer = match dns {
        Ok(addrs) if addrs.is_empty() => "no addresses".to_string(),
        Ok(addrs) => addrs
            .iter()
            .map(|a| format!("{} {}", a.ip(), family(a)))
            .collect::<Vec<_>>()
            .join(", "),
        Err(e) => format!("error: {e}"),
    };
    format!(" [peer {what}; dns {answer}]")
}

/// Host (IPv6 brackets stripped) and port of an S3 endpoint URL.
fn endpoint_host(endpoint: &str) -> Option<(String, u16)> {
    let url = reqwest::Url::parse(endpoint).ok()?;
    let host = url
        .host_str()?
        .trim_start_matches('[')
        .trim_end_matches(']');
    Some((host.to_string(), url.port_or_known_default()?))
}

/// Each address once, in the resolver's order (getaddrinfo can repeat one).
fn unique_addrs(addrs: impl IntoIterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    let mut seen = Vec::new();
    for addr in addrs {
        if !seen.contains(&addr) {
            seen.push(addr);
        }
    }
    seen
}

/// Typed errors for S3 fetching operations.
#[derive(Debug, Error)]
pub enum S3FetchError {
    #[error("S3 credentials error: {0}")]
    Credentials(String),
    #[error("S3 bucket error: {0}")]
    Bucket(String),
    #[error("S3 fetch error: {0}")]
    Fetch(String),
}

/// Chunk data with duration + lifecycle stages from S3 object metadata.
pub struct ChunkData {
    pub data: Vec<u8>,
    pub duration_ms: i64,
    /// Stage A: host clock millis since epoch when the chunker wrote the
    /// chunk to local FS. Backfilled from `x-amz-meta-host-emit-ts` on
    /// the S3 GET response. NULL/None when the chunk was uploaded by a
    /// pre-lifecycle host. Cross-host with VPS clock — see spec section 4.3.
    pub host_emit_ts: Option<i64>,
    /// Stage B: host clock millis since epoch when the uploader received
    /// the S3 200 OK. NOT carried via S3 header (the value is unknown
    /// at PUT time — only after PUT returns). The VPS backfills this
    /// field from the host's `chunk_records.s3_upload_complete_ts` DB
    /// row inside `LifecycleAwarePusher` (Task 18). Always None on the
    /// S3 fetch path; populated downstream.
    pub s3_upload_complete_ts: Option<i64>,
}

pub struct S3Fetcher {
    bucket: Box<Bucket>,
    /// The chunk GET client: idle-bounded, never total-bounded (#432).
    http: reqwest::Client,
    /// The hedge client (#459): same bounds, no connection pool, so the
    /// hedged GET never reuses the stuck connection.
    http_fresh: reqwest::Client,
    /// When an unfinished chunk GET is hedged (#459).
    hedge_after: Duration,
    /// Host + port of the S3 endpoint, resolved again when a GET gets no
    /// response so its error lists the addresses (#459).
    endpoint_host: Option<(String, u16)>,
    /// The last DNS answer for the notes, reused for `DNS_NOTE_TTL` (#459).
    dns_note: std::sync::Mutex<Option<(std::time::Instant, DnsAnswer)>>,
    event_identifier: String,
}

impl S3Fetcher {
    pub fn new(config: &S3Config, event_identifier: &str) -> Result<Self, S3FetchError> {
        Self::build(
            config,
            event_identifier,
            Duration::from_secs(S3_REQUEST_TIMEOUT_SECS),
            Duration::from_secs(S3_GET_IDLE_SECS),
            Duration::from_millis(S3_GET_HEDGE_AFTER_MS),
        )
    }

    /// Test seam: one bound for HEAD and the GET idle, hedge at twice it.
    #[cfg(test)]
    fn new_with_timeout(
        config: &S3Config,
        event_identifier: &str,
        request_timeout: Duration,
    ) -> Result<Self, S3FetchError> {
        Self::build(
            config,
            event_identifier,
            request_timeout,
            request_timeout,
            request_timeout * 2,
        )
    }

    /// Test seam (#459): explicit GET idle bound and hedge delay.
    #[cfg(test)]
    fn new_with_bounds(
        config: &S3Config,
        event_identifier: &str,
        get_idle: Duration,
        hedge_after: Duration,
    ) -> Result<Self, S3FetchError> {
        Self::build(config, event_identifier, get_idle, get_idle, hedge_after)
    }

    /// `head_timeout` is the HEAD total timeout; `get_idle` the chunk GET's
    /// connect and idle-read timeout; `hedge_after` when an unfinished GET is
    /// hedged on a fresh connection (#459).
    fn build(
        config: &S3Config,
        event_identifier: &str,
        head_timeout: Duration,
        get_idle: Duration,
        hedge_after: Duration,
    ) -> Result<Self, S3FetchError> {
        let region = Region::Custom {
            region: config.region.clone(),
            endpoint: config.endpoint.clone(),
        };
        let credentials = Credentials::new(
            Some(&config.access_key_id),
            Some(&config.secret_access_key),
            None,
            None,
            None,
        )
        .map_err(|e| S3FetchError::Credentials(e.to_string()))?;

        // The HEAD request (rust-s3) keeps a TOTAL bound: it has no body. MUST
        // use `with_request_timeout`, NOT `set_request_timeout`: on the tokio
        // backend the latter only sets a dead struct field, while the former
        // rebuilds the cached reqwest client with `.timeout(..)`. Order matters:
        // `with_path_style` then clones that timeout-bearing client. The chunk
        // GET uses `http` below instead (#432).
        let bucket = Bucket::new(&config.bucket, region, credentials)
            .map_err(|e| S3FetchError::Bucket(e.to_string()))?
            .with_request_timeout(head_timeout)
            .map_err(|e| S3FetchError::Bucket(e.to_string()))?
            .with_path_style();

        let http = reqwest::Client::builder()
            .connect_timeout(get_idle)
            .read_timeout(get_idle)
            .build()
            .map_err(|e| S3FetchError::Bucket(error_chain(&e)))?;
        let http_fresh = reqwest::Client::builder()
            .connect_timeout(get_idle)
            .read_timeout(get_idle)
            .pool_max_idle_per_host(0)
            .build()
            .map_err(|e| S3FetchError::Bucket(error_chain(&e)))?;

        Ok(Self {
            bucket,
            http,
            http_fresh,
            hedge_after,
            endpoint_host: endpoint_host(&config.endpoint),
            dns_note: std::sync::Mutex::new(None),
            event_identifier: event_identifier.to_string(),
        })
    }

    /// Fetch a chunk with metadata (duration_ms from S3 object metadata header).
    /// GETs the key `{event}/{seq}.bin` through a presigned URL with the
    /// idle-bounded client (#432), so the `x-amz-meta-*` headers come along.
    ///
    /// #459: a GET still unfinished after `hedge_after` is hedged by a second
    /// GET of the same URL on a fresh connection; the first complete answer
    /// wins and the loser is dropped. Both failing returns the first error.
    pub async fn fetch_chunk_with_meta(
        &self,
        chunk_id: i64,
    ) -> Result<Option<ChunkData>, S3FetchError> {
        let key = format!("{}/{}.bin", self.event_identifier, chunk_id);
        let url = self
            .bucket
            .presign_get(&key, PRESIGN_EXPIRY_SECS, None)
            .await
            .map_err(|e| S3FetchError::Fetch(format!("presign: {e}")))?;

        let first = self.get_once(&self.http, &url, chunk_id);
        tokio::pin!(first);
        tokio::select! {
            r = &mut first => return r,
            _ = tokio::time::sleep(self.hedge_after) => {}
        }
        tracing::warn!(
            chunk_id,
            hedge_after_ms = self.hedge_after.as_millis() as u64,
            "S3 chunk GET unfinished; hedging on a fresh connection (#459)"
        );
        let second = self.get_once(&self.http_fresh, &url, chunk_id);
        tokio::pin!(second);
        tokio::select! {
            r = &mut first => match r {
                Err(e) => {
                    tracing::warn!(chunk_id, "S3 first GET failed while hedged: {e}");
                    second.await.map_err(|_| e)
                }
                ok => {
                    tracing::info!(chunk_id, "S3 hedge: the first GET won");
                    ok
                }
            },
            r = &mut second => match r {
                Err(e) => {
                    tracing::warn!(chunk_id, "S3 hedged GET failed: {e}");
                    first.await
                }
                ok => {
                    tracing::info!(chunk_id, "S3 hedge: the fresh-connection GET won");
                    ok
                }
            },
        }
    }

    /// The addresses the S3 endpoint resolves to, for the error of a GET that
    /// got no response (#459). One answer serves every failure for
    /// `DNS_NOTE_TTL`, so an outage does not pay a lookup per attempt.
    async fn resolve_endpoint(&self) -> DnsAnswer {
        if let Some((at, answer)) = self.dns_note.lock().unwrap().as_ref() {
            if dns_note_is_fresh(at.elapsed()) {
                return answer.clone();
            }
        }
        let answer = self.lookup_endpoint().await;
        *self.dns_note.lock().unwrap() = Some((std::time::Instant::now(), answer.clone()));
        answer
    }

    /// One bounded lookup of the S3 endpoint host.
    async fn lookup_endpoint(&self) -> DnsAnswer {
        let Some((host, port)) = &self.endpoint_host else {
            return Err("endpoint has no host".to_string());
        };
        let lookup = tokio::net::lookup_host((host.as_str(), *port));
        match tokio::time::timeout(Duration::from_secs(DNS_NOTE_TIMEOUT_SECS), lookup).await {
            Ok(Ok(addrs)) => Ok(unique_addrs(addrs)),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err(format!("lookup timed out after {DNS_NOTE_TIMEOUT_SECS}s")),
        }
    }

    /// One GET of a presigned chunk URL on `client`.
    async fn get_once(
        &self,
        client: &reqwest::Client,
        url: &str,
        chunk_id: i64,
    ) -> Result<Option<ChunkData>, S3FetchError> {
        let response = match client
            .get(url)
            .timeout(Duration::from_secs(S3_GET_MAX_SECS))
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                // #459: no response, so no peer. Say whether the connect
                // itself failed, and what the endpoint resolves to now.
                let connect_failed = e.is_connect();
                // Never the URL: it is presigned (access key id + a live
                // signature) and the message goes into the audit row and the
                // dashboard.
                let chain = error_chain(&e.without_url());
                let note = no_peer_note(connect_failed, self.resolve_endpoint().await);
                return Err(S3FetchError::Fetch(format!("reqwest: {chain}{note}")));
            }
        };
        // #459: the address this attempt talked to, and its family.
        let peer = response.remote_addr();
        match response.status().as_u16() {
            200 => {}
            404 => return Ok(None),
            code => {
                return Err(S3FetchError::Fetch(format!(
                    "status {code}{}",
                    peer_note(peer)
                )));
            }
        }
        let header_i64 = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<i64>().ok())
        };
        let duration_ms = header_i64("x-amz-meta-duration-ms").unwrap_or(0);
        let host_emit_ts = header_i64("x-amz-meta-host-emit-ts");
        let data = response.bytes().await.map_err(|e| {
            S3FetchError::Fetch(format!(
                "reqwest: {} (chunk {chunk_id}){}",
                error_chain(&e.without_url()),
                peer_note(peer)
            ))
        })?;
        tracing::debug!(chunk_id, peer = %peer_note(peer), "S3 chunk GET complete");
        // s3_upload_complete_ts (stage B) cannot be carried via S3 header —
        // unknown at PUT time. Always None here; backfilled from
        // chunk_records DB in LifecycleAwarePusher.
        Ok(Some(ChunkData {
            data: data.to_vec(),
            duration_ms,
            host_emit_ts,
            s3_upload_complete_ts: None,
        }))
    }

    /// Get chunk duration via HEAD request (no data download).
    /// Returns `Ok(Some(duration_ms))` for 200, `Ok(None)` for 404.
    pub async fn head_chunk_duration(&self, chunk_id: i64) -> Result<Option<i64>, S3FetchError> {
        let key = format!("{}/{}.bin", self.event_identifier, chunk_id);

        match self.bucket.head_object(&key).await {
            Ok((head, 200)) => {
                let duration_ms = head
                    .metadata
                    .as_ref()
                    .and_then(|m| m.get("duration-ms"))
                    .and_then(|v| v.parse::<i64>().ok())
                    .unwrap_or(0);
                Ok(Some(duration_ms))
            }
            Ok((_, 404)) => Ok(None),
            Ok((_, code)) => Err(S3FetchError::Fetch(format!("HEAD status {}", code))),
            Err(e) => absent_or_fetch_error(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_key_format() {
        // Direct key format: {event}/{seq}.bin
        let key = format!("{}/{}.bin", "evt-123", 42);
        assert_eq!(key, "evt-123/42.bin");
    }

    /// #252/#276 regression: a wedged/blackhole S3 GET MUST be bounded by a
    /// client-side request timeout, not hang until the OS TCP timeout (minutes)
    /// holding a fetch semaphore permit (which starves crash-recovery fetches so
    /// a non-fast endpoint never returns to live — the #252 gap — and blocks the
    /// #276 live-edge hot path).
    ///
    /// A local `TcpListener` ACCEPTS the connection (so connect succeeds and the
    /// GET is sent) but never writes a response — the exact wedged nbg1 GET.
    /// Deterministic + fast: an injected 1s bound; the outer 8s ceiling detects a
    /// regression (unbounded GET -> ceiling trips -> RED; bounded -> the fetcher
    /// returns Err(Fetch) in ~1s -> GREEN). Since #432 the GET's client bounds
    /// this by its connect/idle-read timeouts; a body that stops midway is
    /// `a_body_that_stops_midway_is_bounded`.
    #[tokio::test]
    async fn wedged_s3_get_is_bounded_by_request_timeout() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _accept = tokio::spawn(async move {
            // Hold every accepted socket open, never respond — a true blackhole.
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });

        let config = crate::api::S3Config {
            bucket: "b".to_string(),
            region: "us-east-1".to_string(),
            endpoint: format!("http://{addr}"),
            access_key_id: "k".to_string(),
            secret_access_key: "s".to_string(),
        };

        let fetcher = S3Fetcher::new_with_timeout(&config, "evt", Duration::from_secs(1)).unwrap();

        let result =
            tokio::time::timeout(Duration::from_secs(8), fetcher.fetch_chunk_with_meta(1)).await;

        assert!(
            result.is_ok(),
            "S3 GET must be bounded by a client-side request timeout, not hang on a \
             wedged connection (held a fetch permit -> #252 recovery starvation)"
        );
        assert!(
            matches!(result.unwrap(), Err(S3FetchError::Fetch(_))),
            "a wedged GET must surface as a fetch error (timeout), not a false 404/None"
        );
    }

    /// #432 regression: a body that keeps flowing must complete however long it
    /// takes. Main run 44628833530 lost chunk 145 for ~2 min: every GET of the
    /// 4.8 MB object was cut at the 20 s TOTAL request timeout while its body
    /// was still arriving ("error decoding response body" every ~20 s), and
    /// each retry restarted from byte 0, so the YouTube output froze 48 s.
    ///
    /// A local server sends a 2 MB body in 20 pieces with 150 ms gaps (~3 s in
    /// total) under an injected 1 s bound: never idle for 1 s, but 3x longer
    /// than the bound in total.
    #[tokio::test]
    async fn a_slow_but_flowing_s3_body_completes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        const PIECES: usize = 20;
        const PIECE: usize = 100_000;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut req = [0u8; 4096];
                    let _ = sock.read(&mut req).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\
                         x-amz-meta-duration-ms: 2000\r\n\
                         x-amz-meta-host-emit-ts: 1715380800000\r\n\r\n",
                        PIECES * PIECE
                    );
                    if sock.write_all(head.as_bytes()).await.is_err() {
                        return;
                    }
                    for _ in 0..PIECES {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        if sock.write_all(&[7u8; PIECE]).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });

        let config = crate::api::S3Config {
            bucket: "b".to_string(),
            region: "us-east-1".to_string(),
            endpoint: format!("http://{addr}"),
            access_key_id: "k".to_string(),
            secret_access_key: "s".to_string(),
        };
        let fetcher = S3Fetcher::new_with_timeout(&config, "evt", Duration::from_secs(1)).unwrap();

        let result =
            tokio::time::timeout(Duration::from_secs(20), fetcher.fetch_chunk_with_meta(145))
                .await
                .expect("the fetch itself must end");

        let chunk = result
            .expect("a slow but flowing body must not fail (#432)")
            .expect("the object exists");
        assert_eq!(chunk.data.len(), PIECES * PIECE);
        assert!(chunk.data.iter().all(|&b| b == 7));
        assert_eq!(chunk.duration_ms, 2000);
        assert_eq!(chunk.host_emit_ts, Some(1_715_380_800_000));
    }

    /// Review of #432: a body that stops after the headers must fail at the
    /// idle bound, not hang (reqwest bounds it with a different mechanism
    /// than a server that never answers).
    #[tokio::test]
    async fn a_body_that_stops_midway_is_bounded() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _server = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut req = [0u8; 4096];
                let _ = sock.read(&mut req).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\n")
                    .await;
                let _ = sock.write_all(&[7u8; 10_000]).await;
                held.push(sock); // never sends the rest
            }
        });

        let config = crate::api::S3Config {
            bucket: "b".to_string(),
            region: "us-east-1".to_string(),
            endpoint: format!("http://{addr}"),
            access_key_id: "k".to_string(),
            secret_access_key: "s".to_string(),
        };
        let fetcher = S3Fetcher::new_with_timeout(&config, "evt", Duration::from_secs(1)).unwrap();

        let result =
            tokio::time::timeout(Duration::from_secs(8), fetcher.fetch_chunk_with_meta(1)).await;
        match result {
            Ok(Err(S3FetchError::Fetch(m))) => {
                assert!(
                    m.contains("timed out"),
                    "the cut must read as a timeout: {m}"
                )
            }
            Ok(_) => panic!("a stalled body must fail"),
            Err(_) => panic!("a stalled body must be bounded by the idle timeout"),
        }
    }

    /// #459 regression: on 10.12. every GET of a freshly uploaded chunk sent
    /// its headers and then went idle, each one for the full 20 s idle bound,
    /// so 3 attempts froze every output for ~60 s. A GET that makes no
    /// progress must be hedged: a second GET on a fresh connection starts after
    /// `hedge_after`, and the first complete body wins.
    ///
    /// The first connection sends headers + 10 kB and then holds the socket;
    /// every later connection serves the whole object. The idle bound is 10 s,
    /// so without a hedge the fetch cannot end inside the 3 s ceiling.
    #[tokio::test]
    async fn a_stuck_get_is_hedged_on_a_fresh_connection() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        const BODY: usize = 200_000;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = std::sync::Arc::new(AtomicUsize::new(0));
        let seen = connections.clone();
        let _server = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut sock, _)) = listener.accept().await {
                let n = seen.fetch_add(1, Ordering::SeqCst);
                let mut req = [0u8; 4096];
                let _ = sock.read(&mut req).await;
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {BODY}\r\n\
                     x-amz-meta-duration-ms: 2000\r\n\r\n"
                );
                let _ = sock.write_all(head.as_bytes()).await;
                if n == 0 {
                    let _ = sock.write_all(&[7u8; 10_000]).await;
                    held.push(sock); // the stuck first GET never finishes
                } else {
                    let _ = sock.write_all(&[7u8; BODY]).await;
                }
            }
        });

        let config = crate::api::S3Config {
            bucket: "b".to_string(),
            region: "us-east-1".to_string(),
            endpoint: format!("http://{addr}"),
            access_key_id: "k".to_string(),
            secret_access_key: "s".to_string(),
        };
        let fetcher = S3Fetcher::new_with_bounds(
            &config,
            "evt",
            Duration::from_secs(10),
            Duration::from_millis(300),
        )
        .unwrap();

        let result =
            tokio::time::timeout(Duration::from_secs(3), fetcher.fetch_chunk_with_meta(867))
                .await
                .expect("a stuck first GET must be hedged, not waited out (#459)");
        let chunk = result
            .expect("the hedged GET must deliver the chunk")
            .expect("the object exists");
        assert_eq!(chunk.data.len(), BODY);
        assert!(chunk.data.iter().all(|&b| b == 7));
        assert_eq!(chunk.duration_ms, 2000);
        assert!(
            connections.load(Ordering::SeqCst) >= 2,
            "the hedge must open a second connection, not reuse the stuck one"
        );
    }

    /// #459: a GET that completes before `hedge_after` must not start a
    /// second request (no doubled S3 traffic on a healthy link).
    #[tokio::test]
    async fn a_fast_get_is_not_hedged() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = std::sync::Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();
        let _server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let seen = seen.clone();
                tokio::spawn(async move {
                    let mut req = [0u8; 4096];
                    while let Ok(n) = sock.read(&mut req).await {
                        if n == 0 {
                            return;
                        }
                        seen.fetch_add(1, Ordering::SeqCst);
                        let _ = sock
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
                            .await;
                    }
                });
            }
        });

        let config = crate::api::S3Config {
            bucket: "b".to_string(),
            region: "us-east-1".to_string(),
            endpoint: format!("http://{addr}"),
            access_key_id: "k".to_string(),
            secret_access_key: "s".to_string(),
        };
        let fetcher = S3Fetcher::new_with_bounds(
            &config,
            "evt",
            Duration::from_secs(10),
            Duration::from_millis(500),
        )
        .unwrap();

        let chunk = fetcher
            .fetch_chunk_with_meta(1)
            .await
            .expect("fetch ok")
            .expect("object exists");
        assert_eq!(chunk.data, b"abc");
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert_eq!(
            requests.load(Ordering::SeqCst),
            1,
            "a GET that finished before hedge_after must not be duplicated"
        );
    }

    /// Review of #432: a failed chunk GET goes into the audit row and the
    /// dashboard, so its message must not carry the presigned URL (access key
    /// id + a live signature), whose digits could also misclassify the error.
    #[tokio::test]
    async fn a_failed_get_message_carries_no_presigned_url() {
        let fetcher = refusing_fetcher().await;
        match fetcher.fetch_chunk_with_meta(7).await {
            Err(S3FetchError::Fetch(m)) => {
                assert!(!m.contains("X-Amz-"), "presigned query leaked: {m}");
                assert!(!m.contains("evt/7.bin"), "the URL leaked: {m}");
            }
            other => panic!("expected Err(Fetch), got {:?}", other.map(|o| o.is_some())),
        }
    }

    #[test]
    fn only_a_typed_http_404_is_not_found() {
        assert!(is_not_found(&S3Error::HttpFailWithBody(404, String::new())));
        assert!(!is_not_found(&S3Error::HttpFailWithBody(
            500,
            "404".to_string()
        )));
        assert!(!is_not_found(&S3Error::HttpFail));
    }

    #[test]
    fn a_failed_call_is_absent_only_for_a_typed_404() {
        let absent: Result<Option<i64>, _> =
            absent_or_fetch_error(S3Error::HttpFailWithBody(404, String::new()));
        assert!(matches!(absent, Ok(None)));
        let failed: Result<Option<i64>, _> =
            absent_or_fetch_error(S3Error::HttpFailWithBody(503, "404".to_string()));
        assert!(matches!(failed, Err(S3FetchError::Fetch(m)) if m.contains("503")));
    }

    /// A fetcher whose endpoint refuses every connection (the port was bound
    /// and released): each request fails at once with a transport error.
    async fn refusing_fetcher() -> S3Fetcher {
        let port = {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            l.local_addr().unwrap().port()
        };
        let config = crate::api::S3Config {
            bucket: "b".to_string(),
            region: "us-east-1".to_string(),
            endpoint: format!("http://127.0.0.1:{port}"),
            access_key_id: "k".to_string(),
            secret_access_key: "s".to_string(),
        };
        S3Fetcher::new_with_timeout(&config, "evt", Duration::from_secs(2)).unwrap()
    }

    /// A transport error is never "absent", even when its text contains "404":
    /// reqwest's message carries the URL, so a failed GET of chunk 404 / 1404 /
    /// 4041 read as a clean 404 = genuine exhaustion on the VPS (a false rescue
    /// while the stream still exists on S3). Main CI 37686250955 hit the same
    /// misread through a random port containing "404".
    #[tokio::test]
    async fn a_failed_get_of_chunk_404_is_an_error_not_absent() {
        let fetcher = refusing_fetcher().await;
        for chunk_id in [404, 1404, 4041] {
            let r = fetcher.fetch_chunk_with_meta(chunk_id).await;
            assert!(
                matches!(r, Err(S3FetchError::Fetch(_))),
                "chunk {chunk_id}: a refused GET must be Err(Fetch), got {:?}",
                r.map(|o| o.is_some())
            );
        }
    }

    #[tokio::test]
    async fn a_failed_head_of_chunk_404_is_an_error_not_absent() {
        let fetcher = refusing_fetcher().await;
        for chunk_id in [404, 1404, 4041] {
            let r = fetcher.head_chunk_duration(chunk_id).await;
            assert!(
                matches!(r, Err(S3FetchError::Fetch(_))),
                "chunk {chunk_id}: a refused HEAD must be Err(Fetch), got {r:?}"
            );
        }
    }

    #[test]
    fn chunk_data_has_lifecycle_header_fields() {
        // Compile-time assertion: ChunkData carries host_emit_ts and
        // s3_upload_complete_ts (both Option<i64> millis since epoch).
        // The fetcher backfills them from x-amz-meta-* response headers.
        let cd = ChunkData {
            data: vec![],
            duration_ms: 2000,
            host_emit_ts: Some(1715380800000),
            s3_upload_complete_ts: Some(1715380800120),
        };
        assert_eq!(cd.host_emit_ts, Some(1715380800000));
        assert_eq!(cd.s3_upload_complete_ts, Some(1715380800120));
    }
}

#[cfg(test)]
#[path = "s3_fetch_peer_tests.rs"]
mod peer_tests;
