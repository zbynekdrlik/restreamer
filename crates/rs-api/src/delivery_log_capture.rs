//! Post-mortem delivery-log capture (#307).
//!
//! At delivery stop we want the VPS's `rs-delivery.log` even when the VPS is
//! unreachable/dead — otherwise "why did the VPS die" is unanswerable (2× live
//! incident 2026-07-22, run 29897271675: the VPS went fully unreachable
//! mid-soak, the at-stop HTTP fetch could not reach it, and cleanup deleted the
//! server, leaving zero evidence).
//!
//! Two sources are tried, in order of freshness:
//!   1. **HTTP** `GET {vps}:8000/api/logs` — the complete, structured, freshest
//!      log, but needs a live VPS.
//!   2. **S3 fallback** — the cloud-init `log-uploader.sh` uploads
//!      `rs-delivery.log` to `s3://{bucket}/delivery-logs/{hostname}-{tag}.log`
//!      every 15s, so the last snapshot survives the VPS's death. The guest
//!      hostname equals the Hetzner server name, which is `instance.name`
//!      (`rs-delivery-evt{event_id}`); the tag is derived from the instance's
//!      auth token, so two instances of one event never share a key (#449).
//!      A VPS started by a pre-#449 host uploads to the untagged legacy key
//!      `delivery-logs/{hostname}.log`, read once when the tagged one is absent.
//!
//! Both are read (#449): the HTTP ring is only the session head + newest tail,
//! the S3 copy is the whole file, so the longer of the two is persisted.
//!
//! Only when BOTH fail do we emit a loud `delivery_log_lost` audit row so the
//! evidence gap is VISIBLE (the previous behavior failed silently).
//!
//! The per-VPS S3 log object is reaped on instance deletion
//! ([`cleanup_delivery_log_s3`]) so the `delivery-logs/` prefix — which lives
//! outside the per-event prefixes the chunk-wipe targets — does not accumulate.

use std::path::PathBuf;
use std::time::Duration;

use rs_core::audit::{Action, AuditRow, Severity, Source};
use rs_core::config::Config;
use rs_core::db;
use rs_core::models::DeliveryInstance;
use sqlx::SqlitePool;
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::delivery_helpers::persist_delivery_log_to_disk;

/// S3 object key under which a VPS uploads its own `rs-delivery.log`
/// (cloud-init `log-uploader.sh`: `delivery-logs/$(hostname)-{tag}.log`). The
/// guest hostname equals the Hetzner server name, which is `instance.name`.
/// The tag comes from the per-instance auth token (#449): a stop then restart,
/// or the stale-row orphan path, gives two instances of one event the same
/// name, and a name-only key let one instance's reap delete the other's log.
pub(crate) fn delivery_log_s3_key(instance: &DeliveryInstance) -> String {
    rs_cloud::delivery_log_s3_key(&instance.name, &instance.auth_token)
}

/// The untagged pre-#449 key, `delivery-logs/{name}.log`. A VPS started by an
/// older host (before the upgrade) still uploads there, so the capture reads
/// it once when the tagged key is absent, and the reap then deletes it.
pub(crate) fn legacy_delivery_log_s3_key(instance: &DeliveryInstance) -> String {
    format!("delivery-logs/{}.log", instance.name)
}

/// Where the capture reads the live VPS log and writes its disk copy.
/// Production always uses [`LogCaptureEnv::default`] (the VPS API port and
/// `Config::delivery_log_dir()`); tests point both at a mock server and a
/// temp dir so nothing depends on what listens on the host's own :8000.
#[derive(Debug, Clone)]
pub(crate) struct LogCaptureEnv {
    /// Port of the VPS `rs-delivery` HTTP API (`GET /api/logs`).
    pub(crate) vps_http_port: u16,
    /// Directory the captured log is written to.
    pub(crate) log_dir: PathBuf,
}

impl Default for LogCaptureEnv {
    fn default() -> Self {
        Self {
            vps_http_port: crate::delivery_fast_delay::VPS_API_PORT,
            log_dir: Config::delivery_log_dir(),
        }
    }
}

/// Where the captured post-mortem log came from — the pure decision core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LogCaptureOutcome {
    /// The live VPS HTTP endpoint returned a non-empty log (freshest source).
    FromHttp(String),
    /// The VPS was unreachable/empty over HTTP; the S3 fallback copy had it.
    FromS3(String),
    /// Neither source yielded a log — loud `delivery_log_lost` territory.
    Lost { reason: String },
}

/// Pure source-selection: prefer the HTTP log unless the S3 copy is longer;
/// fall back to the S3 copy; otherwise LOST with a machine-readable reason.
/// HTTP-/S3-free so it is directly unit-testable.
///
/// The HTTP ring holds only the session head + the newest tail (rs-delivery
/// `VPS_LOG_HEAD_ENTRIES`/`_TAIL_ENTRIES`), while the S3 copy is the whole
/// on-disk file, so an incident in the middle of a long session is only in S3
/// (#449). S3 trails HTTP by up to one 15 s upload, so S3 wins only when it
/// is longer.
///
/// * `http_log` — `Some(text)` when the HTTP fetch succeeded (text may be
///   empty), `None` when it failed/was unreachable.
/// * `s3_log` — `Ok(Some(text))` when the S3 object was fetched (may be empty),
///   `Ok(None)` when the object was absent (404), `Err(msg)` on an S3 error.
pub(crate) fn decide_log_capture(
    http_log: Option<String>,
    s3_log: Result<Option<String>, String>,
) -> LogCaptureOutcome {
    if let Some(text) = http_log {
        if !text.is_empty() {
            return match s3_log {
                Ok(Some(s3)) if s3.len() > text.len() => LogCaptureOutcome::FromS3(s3),
                _ => LogCaptureOutcome::FromHttp(text),
            };
        }
    }
    match s3_log {
        Ok(Some(text)) if !text.is_empty() => LogCaptureOutcome::FromS3(text),
        Ok(Some(_)) => LogCaptureOutcome::Lost {
            reason: "s3_object_empty".to_string(),
        },
        Ok(None) => LogCaptureOutcome::Lost {
            reason: "s3_object_missing".to_string(),
        },
        Err(e) => LogCaptureOutcome::Lost {
            reason: format!("s3_error: {e}"),
        },
    }
}

/// Fetch the VPS's log over HTTP (`GET /api/logs?limit=20000`) and render it as
/// chronological text lines. Returns `None` when the VPS is unreachable / the
/// response is non-success / the body cannot be parsed (all the cases where the
/// S3 fallback must take over). `Some("")` is possible for a reachable VPS with
/// an empty log and is treated as "try S3" by the decider.
async fn fetch_vps_log_http(instance: &DeliveryInstance, port: u16) -> Option<String> {
    let client = reqwest::Client::new();
    // #424: the whole VPS buffer: its pinned session start, the gap line and
    // the newest tail (rs-delivery `VPS_LOG_HEAD_ENTRIES`/`_TAIL_ENTRIES`).
    let url = format!("http://{}:{port}/api/logs?limit=20000", instance.ipv4);
    let resp = match client
        .get(&url)
        .bearer_auth(&instance.auth_token)
        .timeout(Duration::from_secs(10))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => {
            warn!(status = %r.status(), "VPS log capture returned non-success");
            return None;
        }
        Err(e) => {
            warn!("VPS log capture failed (VPS may be unresponsive): {e}");
            return None;
        }
    };
    let body = match resp.json::<serde_json::Value>().await {
        Ok(b) => b,
        Err(e) => {
            warn!("Failed to parse VPS log response: {e}");
            return None;
        }
    };
    // The /api/logs endpoint returns newest-first; store chronologically.
    let text = body["entries"]
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .rev()
                .map(|e| {
                    format!(
                        "[{}] {} {}",
                        e["level"].as_str().unwrap_or("?"),
                        e["target"].as_str().unwrap_or("?"),
                        e["message"].as_str().unwrap_or("")
                    )
                })
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    Some(text)
}

/// The S3 read of one instance's log: the key it settled on and what it got.
struct S3LogFetch {
    /// The key the result belongs to: the tagged key, or the legacy key when
    /// the tagged one was absent and the legacy read found something or
    /// errored. The reap deletes (or keeps) this key.
    key: String,
    /// `Ok(None)` = object absent, `Err` = S3 error.
    result: Result<Option<String>, String>,
}

/// Fetch the S3 copy of the VPS log (`delivery-logs/<name>-<tag>.log`). When
/// that key is absent, read the legacy `delivery-logs/<name>.log` once: a VPS
/// started by a pre-#449 host uploads there.
async fn fetch_delivery_log_from_s3(config: &Config, instance: &DeliveryInstance) -> S3LogFetch {
    let key = delivery_log_s3_key(instance);
    let s3 = match rs_endpoint::s3::S3Client::new(&config.s3) {
        Ok(s3) => s3,
        Err(e) => {
            return S3LogFetch {
                key,
                result: Err(format!("s3 init: {e}")),
            };
        }
    };
    let result = get_log_object(&s3, &key).await;
    if !matches!(result, Ok(None)) {
        return S3LogFetch { key, result };
    }
    let legacy = legacy_delivery_log_s3_key(instance);
    match get_log_object(&s3, &legacy).await {
        Ok(None) => S3LogFetch {
            key,
            result: Ok(None),
        },
        legacy_result => {
            info!(
                instance_id = instance.id,
                key = %legacy,
                "tagged S3 log key absent, read the legacy key of an older host's VPS (#449)"
            );
            S3LogFetch {
                key: legacy,
                result: legacy_result,
            }
        }
    }
}

/// One bounded S3 GET of a log object. `Ok(None)` = absent, `Err` = S3 error.
async fn get_log_object(
    s3: &rs_endpoint::s3::S3Client,
    key: &str,
) -> Result<Option<String>, String> {
    match tokio::time::timeout(Duration::from_secs(15), s3.get_object_string(key)).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("s3 get timed out after 15s".to_string()),
    }
}

/// Proof that the #307 capture ran for one instance. The ONLY way to reap the
/// per-VPS S3 log object is [`cleanup_delivery_log_s3`], and it consumes this
/// token, which only [`capture_delivery_log_before_delete`] can make. So no
/// path can delete the S3 fallback copy before it was captured (#449: a stop
/// of a `failed` instance skipped the capture yet reaped the object, and the
/// 2.12. VPS log of event 9396 was lost).
#[must_use = "reap the S3 log object with cleanup_delivery_log_s3 once the VPS is deleted"]
#[derive(Debug)]
pub(crate) struct CapturedDeliveryLog {
    s3_key: String,
    /// `Some(reason)` when the S3 object may still be the only copy of the
    /// log, so the reap must keep it: the log was persisted nowhere, or the S3
    /// fetch errored (not a 404) and said nothing about the object.
    keep_reason: Option<&'static str>,
}

/// Why the S3 log object must survive the reap, if it must (#449). Pure, so the
/// keep/reap boundary is unit-testable.
///
/// * `persisted` - `Some(ok)` when a log was captured and `ok` says whether it
///   landed in the DB or on disk; `None` when nothing was captured.
/// * `s3_errored` - the S3 fetch failed with an error (not a 404). It keeps
///   the object even when the HTTP ring was persisted: the ring is only the
///   session head + newest tail, the S3 object may be the only FULL copy.
pub(crate) fn s3_keep_reason(persisted: Option<bool>, s3_errored: bool) -> Option<&'static str> {
    match persisted {
        Some(false) => Some("log_persisted_nowhere"),
        _ if s3_errored => Some("s3_fetch_error"),
        _ => None,
    }
}

/// Capture the VPS log before the instance is deleted (#307). Tries the live
/// HTTP endpoint first, then the S3 fallback copy; persists whichever it gets
/// to the DB and to disk (`C:\ProgramData\Restreamer\delivery-logs\`). When
/// BOTH sources fail, emits a loud `delivery_log_lost` audit row so the
/// evidence gap is visible instead of silent.
///
/// Runs for EVERY instance status (#449): a `failed` / unreachable VPS is the
/// case where the S3 copy is the only evidence left. Returns the token the
/// S3 reap needs; it tells the reap to keep the S3 object when the log was
/// persisted nowhere or the S3 fetch errored.
///
/// A `delivery_logs` row that already exists for the instance means an
/// earlier (repeat or racing) stop captured it: no second capture and no false
/// `delivery_log_lost` row, and the token lets the reap go ahead.
pub(crate) async fn capture_delivery_log_before_delete(
    config: &Config,
    audit_tx: Option<&mpsc::Sender<AuditRow>>,
    pool: &SqlitePool,
    instance: &DeliveryInstance,
    env: &LogCaptureEnv,
) -> CapturedDeliveryLog {
    match db::delivery_log_exists(pool, instance.id).await {
        Ok(true) => {
            info!(
                instance_id = instance.id,
                "VPS log already captured by an earlier stop, skipping the capture (#449)"
            );
            return CapturedDeliveryLog {
                s3_key: delivery_log_s3_key(instance),
                keep_reason: None,
            };
        }
        Ok(false) => {}
        Err(e) => warn!(
            instance_id = instance.id,
            "could not check for an earlier VPS log capture, capturing: {e}"
        ),
    }

    let http_log = fetch_vps_log_http(instance, env.vps_http_port).await;
    // Always read S3 too: the HTTP ring is only the session head + newest
    // tail, the S3 copy is the whole file, and it is reaped right after (#449).
    let S3LogFetch {
        key: s3_key,
        result: s3_log,
    } = fetch_delivery_log_from_s3(config, instance).await;
    let http_ok = matches!(&http_log, Some(t) if !t.is_empty());

    let s3_errored = s3_log.is_err();

    let persisted = match decide_log_capture(http_log, s3_log) {
        LogCaptureOutcome::FromHttp(log_text) => {
            Some(persist_captured_log(pool, instance, &log_text, "http", &env.log_dir).await)
        }
        LogCaptureOutcome::FromS3(log_text) => {
            if http_ok {
                info!(
                    instance_id = instance.id,
                    key = %s3_key,
                    "S3 VPS log is longer than the HTTP head+tail ring, persisting S3 (#449)"
                );
            } else {
                info!(
                    instance_id = instance.id,
                    key = %s3_key,
                    "Recovered VPS log from S3 after at-stop HTTP fetch failed (#307)"
                );
            }
            Some(persist_captured_log(pool, instance, &log_text, "s3", &env.log_dir).await)
        }
        LogCaptureOutcome::Lost { reason } => {
            let key = s3_key.clone();
            warn!(
                instance_id = instance.id,
                key = %key,
                reason,
                "delivery_log_lost: no post-mortem log from HTTP or S3 (#307)"
            );
            if let Some(tx) = audit_tx {
                rs_core::audit::record(
                    tx,
                    AuditRow {
                        severity: Severity::Error,
                        source: Source::Delivery,
                        event_id: instance.event_id,
                        instance_id: Some(instance.id),
                        endpoint: None,
                        action: Action::DeliveryLogLost,
                        detail: serde_json::json!({
                            "instance_name": instance.name,
                            "s3_key": key,
                            "reason": reason,
                        }),
                        ts_override: None,
                    },
                );
            }
            None
        }
    };
    CapturedDeliveryLog {
        s3_key,
        keep_reason: s3_keep_reason(persisted, s3_errored),
    }
}

/// Persist a captured log to the DB row and to disk. Best-effort: failures are
/// logged, never propagated. Returns true when at least one copy landed.
async fn persist_captured_log(
    pool: &SqlitePool,
    instance: &DeliveryInstance,
    log_text: &str,
    source: &str,
    log_dir: &std::path::Path,
) -> bool {
    let in_db = match db::insert_delivery_log(pool, instance.id, instance.event_id, log_text).await
    {
        Ok(()) => {
            info!(
                instance_id = instance.id,
                lines = log_text.lines().count(),
                source,
                "Captured VPS logs before deletion"
            );
            true
        }
        Err(e) => {
            warn!(source, "Failed to persist VPS logs: {e}");
            false
        }
    };
    let on_disk = persist_delivery_log_to_disk(log_dir, instance.id, instance.event_id, log_text);
    in_db || on_disk
}

/// Reap the per-VPS S3 log object when its instance is deleted so the
/// `delivery-logs/` prefix does not accumulate (#307). Best-effort — a failure
/// only logs (the object is small and re-used per event_id anyway). Takes the
/// capture token, so the capture always ran first (#449), and keeps the object
/// when the token says it may be the only copy of the log.
pub(crate) async fn cleanup_delivery_log_s3(config: &Config, captured: CapturedDeliveryLog) {
    let key = captured.s3_key;
    if let Some(reason) = captured.keep_reason {
        warn!(
            key = %key,
            reason,
            "keeping the per-VPS S3 log object: it may be the only copy of the log (#449)"
        );
        return;
    }
    let s3 = match rs_endpoint::s3::S3Client::new(&config.s3) {
        Ok(s3) => s3,
        Err(e) => {
            warn!(key = %key, "delivery-log S3 cleanup skipped (s3 init failed): {e}");
            return;
        }
    };
    match tokio::time::timeout(Duration::from_secs(15), s3.delete_object(&key)).await {
        Ok(Ok(())) => info!(key = %key, "Reaped per-VPS S3 log object on instance deletion (#307)"),
        Ok(Err(e)) => warn!(key = %key, "delivery-log S3 cleanup failed: {e}"),
        Err(_) => warn!(key = %key, "delivery-log S3 cleanup timed out after 15s"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_object_is_kept_only_when_it_may_be_the_only_copy() {
        assert_eq!(s3_keep_reason(Some(true), false), None);
        // A log persisted from HTTP (the head + tail ring) while the S3 GET
        // errored: the S3 object may be the only FULL copy.
        assert_eq!(s3_keep_reason(Some(true), true), Some("s3_fetch_error"));
        assert_eq!(
            s3_keep_reason(Some(false), false),
            Some("log_persisted_nowhere")
        );
        assert_eq!(s3_keep_reason(None, true), Some("s3_fetch_error"));
        assert_eq!(s3_keep_reason(None, false), None);
    }

    #[test]
    fn s3_key_uses_hostname_stem_plus_instance_tag() {
        let instance = DeliveryInstance {
            id: 1,
            hetzner_id: 1,
            name: "rs-delivery-evt42".into(),
            ipv4: String::new(),
            status: "running".into(),
            server_type: "cpx22".into(),
            event_id: Some(42),
            auth_token: "tok".into(),
            created_at: String::new(),
            last_health_at: None,
        };
        assert_eq!(
            delivery_log_s3_key(&instance),
            format!(
                "delivery-logs/rs-delivery-evt42-{}.log",
                rs_cloud::delivery_log_tag("tok")
            )
        );
    }

    #[test]
    fn http_log_wins_when_present() {
        let out = decide_log_capture(Some("boot ok\npanic".into()), Ok(Some("stale".into())));
        assert_eq!(out, LogCaptureOutcome::FromHttp("boot ok\npanic".into()));
    }

    #[test]
    fn a_longer_s3_copy_beats_the_http_ring_only_when_longer() {
        let ring = "head\ntail".to_string();
        assert_eq!(
            decide_log_capture(Some(ring.clone()), Ok(Some("head\nmid\ntail".into()))),
            LogCaptureOutcome::FromS3("head\nmid\ntail".into())
        );
        // Same length: S3 trails HTTP by one upload, keep the fresher HTTP.
        assert_eq!(
            decide_log_capture(Some(ring.clone()), Ok(Some("HEAD\nTAIL".into()))),
            LogCaptureOutcome::FromHttp(ring.clone())
        );
        assert_eq!(
            decide_log_capture(Some(ring.clone()), Err("boom".into())),
            LogCaptureOutcome::FromHttp(ring)
        );
    }

    #[test]
    fn legacy_key_is_the_untagged_name() {
        let instance = DeliveryInstance {
            id: 1,
            hetzner_id: 1,
            name: "rs-delivery-evt42".into(),
            ipv4: String::new(),
            status: "running".into(),
            server_type: "cpx22".into(),
            event_id: Some(42),
            auth_token: "tok".into(),
            created_at: String::new(),
            last_health_at: None,
        };
        assert_eq!(
            legacy_delivery_log_s3_key(&instance),
            "delivery-logs/rs-delivery-evt42.log"
        );
    }

    #[test]
    fn empty_http_falls_back_to_s3() {
        // Reachable-but-empty HTTP must not shadow a real S3 copy.
        let out = decide_log_capture(Some(String::new()), Ok(Some("s3 body".into())));
        assert_eq!(out, LogCaptureOutcome::FromS3("s3 body".into()));
    }

    #[test]
    fn unreachable_http_uses_s3() {
        let out = decide_log_capture(None, Ok(Some("s3 body".into())));
        assert_eq!(out, LogCaptureOutcome::FromS3("s3 body".into()));
    }

    #[test]
    fn both_missing_is_lost_with_reason() {
        // HTTP unreachable + S3 object absent → loud delivery_log_lost.
        assert_eq!(
            decide_log_capture(None, Ok(None)),
            LogCaptureOutcome::Lost {
                reason: "s3_object_missing".into()
            }
        );
        // HTTP unreachable + S3 error.
        assert_eq!(
            decide_log_capture(None, Err("connection reset".into())),
            LogCaptureOutcome::Lost {
                reason: "s3_error: connection reset".into()
            }
        );
        // HTTP empty + S3 empty.
        assert_eq!(
            decide_log_capture(Some(String::new()), Ok(Some(String::new()))),
            LogCaptureOutcome::Lost {
                reason: "s3_object_empty".into()
            }
        );
    }
}
