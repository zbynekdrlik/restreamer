use super::*;

#[test]
fn chunk_key_format() {
    let key = S3Client::chunk_key("evt-123", 1);
    assert_eq!(key, "evt-123/1.bin");
}

#[test]
fn chunk_key_with_client_uuid_prefix() {
    // With the #114 format, the caller passes a composite identifier
    // `{client_uuid}/{event_name}` so the key nests naturally under the
    // client UUID.
    let key = S3Client::chunk_key("abc-uuid/sunday-service", 7);
    assert_eq!(key, "abc-uuid/sunday-service/7.bin");
}

#[test]
fn upload_chunk_key_is_simple() {
    let key = S3Client::chunk_key("sunday-service-2026", 42);
    assert!(!key.contains('_'), "key should have no underscores: {key}");
    assert!(key.ends_with(".bin"), "key should end with .bin: {key}");
}

#[test]
fn strip_event_from_common_prefix_removes_base_and_slash() {
    let out = strip_event_from_common_prefix("abc-uuid/sunday-service/", "abc-uuid/");
    assert_eq!(out, Some("sunday-service".to_string()));
}

#[test]
fn strip_event_from_common_prefix_no_match_returns_full() {
    // If S3 returns a prefix outside the base (e.g. another installation
    // in a shared bucket), we return the full name rather than silently
    // dropping it — the caller can decide.
    let out = strip_event_from_common_prefix("other-uuid/event/", "abc-uuid/");
    assert_eq!(out, Some("other-uuid/event".to_string()));
}

#[test]
fn strip_event_from_common_prefix_empty_after_strip_is_none() {
    // The base prefix itself (no event underneath) should yield None.
    let out = strip_event_from_common_prefix("abc-uuid/", "abc-uuid/");
    assert_eq!(out, None);
}

// ----- rescue_video_key_from_url (#115) -----

fn test_s3_client(endpoint: &str) -> S3Client {
    S3Client::new(&S3Config {
        bucket: "test-bucket".to_string(),
        region: "us-east-1".to_string(),
        endpoint: endpoint.to_string(),
        access_key_id: "key".to_string(),
        secret_access_key: "secret".to_string(),
    })
    .unwrap()
}

#[test]
fn only_a_typed_http_404_is_not_found() {
    use s3::error::S3Error;
    assert!(is_not_found(&S3Error::HttpFailWithBody(404, String::new())));
    assert!(!is_not_found(&S3Error::HttpFailWithBody(
        500,
        "not found 404".to_string()
    )));
    assert!(!is_not_found(&S3Error::HttpFail));
}

#[test]
fn a_failed_get_is_absent_only_for_a_typed_404() {
    use s3::error::S3Error;
    let absent: Result<Option<String>, _> =
        absent_or_get_error("k", S3Error::HttpFailWithBody(404, String::new()));
    assert!(matches!(absent, Ok(None)));
    let failed: Result<Option<String>, _> =
        absent_or_get_error("k/404.log", S3Error::HttpFailWithBody(503, String::new()));
    assert!(
        matches!(failed, Err(EndpointError::S3(m)) if m.contains("k/404.log") && m.contains("503"))
    );
}

/// A transport error is never "absent", even when its text contains "404"
/// or "not found": reqwest's message carries the URL (key + port), so a
/// refused GET of `delivery-logs/vps-404.log` used to read as Ok(None).
#[tokio::test]
async fn get_object_string_refused_is_an_error_not_absent() {
    let port = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    };
    let client = test_s3_client(&format!("http://127.0.0.1:{port}"));
    for key in ["delivery-logs/vps-404.log", "delivery-logs/not found.log"] {
        let r = client.get_object_string(key).await;
        assert!(r.is_err(), "{key}: a refused GET must be Err, got {r:?}");
    }
}

#[test]
fn rescue_video_key_from_url_extracts_key_for_own_bucket() {
    let client = test_s3_client("http://localhost:9000");
    let url = format!("{}/rescue-videos/abc-123.flv", client.bucket.url());
    assert_eq!(
        client.rescue_video_key_from_url(&url),
        Some("rescue-videos/abc-123.flv".to_string())
    );
}

#[test]
fn rescue_video_key_from_url_round_trips_with_upload_public_object_format() {
    // Mirrors exactly how upload_public_object builds its returned URL:
    // format!("{}/{}", self.bucket.url(), key).
    let client = test_s3_client("http://localhost:9000");
    let key = "rescue-videos/deadbeef.flv";
    let uploaded_url = format!("{}/{}", client.bucket.url(), key);
    assert_eq!(
        client.rescue_video_key_from_url(&uploaded_url),
        Some(key.to_string())
    );
}

#[test]
fn rescue_video_key_from_url_rejects_externally_hosted_url() {
    let client = test_s3_client("http://localhost:9000");
    assert_eq!(
        client.rescue_video_key_from_url("https://s3.example.com/rescue-video.mp4"),
        None
    );
}

#[test]
fn rescue_video_key_from_url_rejects_different_bucket() {
    let client = test_s3_client("http://localhost:9000");
    assert_eq!(
        client
            .rescue_video_key_from_url("http://localhost:9000/other-bucket/rescue-videos/abc.flv"),
        None
    );
}

#[test]
fn rescue_video_key_from_url_rejects_bare_prefix_with_no_object() {
    let client = test_s3_client("http://localhost:9000");
    let url = format!("{}/rescue-videos/", client.bucket.url());
    assert_eq!(client.rescue_video_key_from_url(&url), None);
}

#[test]
fn rescue_video_key_from_url_rejects_nested_path() {
    let client = test_s3_client("http://localhost:9000");
    let url = format!("{}/rescue-videos/sub/abc.flv", client.bucket.url());
    assert_eq!(client.rescue_video_key_from_url(&url), None);
}

#[test]
fn s3_client_rejects_empty_credentials() {
    let config = S3Config {
        bucket: "test".to_string(),
        region: "us-east-1".to_string(),
        endpoint: "http://localhost:9000".to_string(),
        access_key_id: String::new(),
        secret_access_key: String::new(),
    };
    // Should still construct (empty creds are valid for some providers)
    let result = S3Client::new(&config);
    assert!(result.is_ok());
}

// ----- transient-error classifier (#235 round 4 hardening) -----

#[test]
fn classifies_status_5xx_as_transient() {
    for code in [" 500", " 502", " 503", " 504"] {
        let msg = format!("upload returned status{code}");
        assert!(
            is_transient_s3_error(&msg),
            "{msg:?} must classify as transient (HTTP {code})"
        );
    }
    assert!(is_transient_s3_error("S3 error: 5xx response"));
    assert!(is_transient_s3_error(
        "S3 error: upload failed: Got HTTP 504 with content ''"
    ));
}

#[test]
fn classifies_network_errors_as_transient() {
    for marker in [
        "connection refused",
        "connection reset",
        "operation timed out",
        "request timeout",
        "gateway error",
        "InternalError occurred",
        "ServiceUnavailable",
        "SlowDown - please retry",
    ] {
        assert!(
            is_transient_s3_error(marker),
            "{marker:?} must classify as transient"
        );
    }
}

#[test]
fn does_not_classify_4xx_as_transient() {
    // Pure 4xx responses from the rs-s3 wrapper -- not retried.
    for msg in [
        "upload returned status 400",
        "upload returned status 401",
        "upload returned status 403",
        "upload returned status 404",
        "delete object returned status 409",
        "AccessDenied: invalid signature",
        "NoSuchBucket",
    ] {
        assert!(
            !is_transient_s3_error(msg),
            "{msg:?} must NOT classify as transient (4xx surfaces immediately to outer queue)"
        );
    }
}

// ----- with_internal_retry semantics -----

use std::sync::Mutex;

#[tokio::test]
async fn retry_succeeds_immediately_when_op_ok() {
    let calls = std::sync::Arc::new(Mutex::new(0u32));
    let calls_c = std::sync::Arc::clone(&calls);
    let r: Result<u32, EndpointError> = with_internal_retry("ok-first", move || {
        let c = std::sync::Arc::clone(&calls_c);
        async move {
            *c.lock().unwrap() += 1;
            Ok(42)
        }
    })
    .await;
    assert_eq!(r.unwrap(), 42);
    assert_eq!(
        *calls.lock().unwrap(),
        1,
        "should call op exactly once on success"
    );
}

#[tokio::test]
async fn retry_recovers_on_transient_then_succeeds() {
    let calls = std::sync::Arc::new(Mutex::new(0u32));
    let calls_c = std::sync::Arc::clone(&calls);
    let r: Result<&'static str, EndpointError> =
        with_internal_retry("transient-then-ok", move || {
            let c = std::sync::Arc::clone(&calls_c);
            async move {
                let mut g = c.lock().unwrap();
                *g += 1;
                let n = *g;
                drop(g);
                if n < 2 {
                    Err(EndpointError::S3(
                        "upload failed: Got HTTP 504 with content ''".into(),
                    ))
                } else {
                    Ok("ok")
                }
            }
        })
        .await;
    assert_eq!(r.unwrap(), "ok");
    assert_eq!(
        *calls.lock().unwrap(),
        2,
        "should retry once after transient and succeed on attempt 2"
    );
}

#[tokio::test]
async fn retry_surfaces_4xx_immediately_without_retry() {
    let calls = std::sync::Arc::new(Mutex::new(0u32));
    let calls_c = std::sync::Arc::clone(&calls);
    let r: Result<(), EndpointError> = with_internal_retry("4xx-no-retry", move || {
        let c = std::sync::Arc::clone(&calls_c);
        async move {
            *c.lock().unwrap() += 1;
            Err(EndpointError::S3("upload returned status 403".into()))
        }
    })
    .await;
    assert!(r.is_err(), "4xx must surface as error");
    assert_eq!(
        *calls.lock().unwrap(),
        1,
        "must NOT retry on 4xx (op called once only)"
    );
}

#[tokio::test]
async fn retry_exhausts_budget_on_persistent_transient() {
    let calls = std::sync::Arc::new(Mutex::new(0u32));
    let calls_c = std::sync::Arc::clone(&calls);
    let r: Result<(), EndpointError> = with_internal_retry("persistent-5xx", move || {
        let c = std::sync::Arc::clone(&calls_c);
        async move {
            *c.lock().unwrap() += 1;
            Err(EndpointError::S3(
                "S3 error: upload failed: Got HTTP 504 with content ''".into(),
            ))
        }
    })
    .await;
    assert!(r.is_err(), "exhausted budget must surface error");
    assert_eq!(
        *calls.lock().unwrap(),
        S3_OP_INTERNAL_RETRIES + 1,
        "must attempt initial + S3_OP_INTERNAL_RETRIES retries before giving up"
    );
}

// --- #442: the pre-start wipe must ignore chunks of the starting session ---

fn t(s: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(s)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

#[test]
fn older_object_counts_as_leftover() {
    assert!(is_older_than_cutoff(
        "2026-12-02T00:50:02.123Z",
        t("2026-12-02T03:01:50Z")
    ));
}

#[test]
fn object_uploaded_after_cutoff_is_not_a_leftover() {
    // The 2.12. failure: a live chunk of the new session landed during a
    // 22 s wipe and was counted as "not clean".
    assert!(!is_older_than_cutoff(
        "2026-12-02T03:02:05.500Z",
        t("2026-12-02T03:01:50Z")
    ));
}

#[test]
fn object_at_exactly_the_cutoff_is_not_a_leftover() {
    assert!(!is_older_than_cutoff(
        "2026-12-02T03:01:50.000Z",
        t("2026-12-02T03:01:50Z")
    ));
}

#[test]
fn unparsable_timestamp_counts_as_leftover() {
    assert!(is_older_than_cutoff(
        "not a date",
        t("2026-12-02T03:01:50Z")
    ));
    assert!(is_older_than_cutoff("", t("2026-12-02T03:01:50Z")));
}

// ----- delete/count against an in-process mock S3 (#442) -----

/// A minimal stateful S3: ListObjectsV2 (`GET /{bucket}?list-type=2&prefix=`)
/// and `DELETE /{bucket}/{key}`, over a shared `key -> LastModified` map.
#[derive(Clone, Default)]
struct MockBucket {
    objects: Arc<Mutex<std::collections::BTreeMap<String, String>>>,
    deletes: Arc<std::sync::atomic::AtomicUsize>,
}

impl MockBucket {
    fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }
}

async fn mock_list(
    axum::extract::State(m): axum::extract::State<MockBucket>,
    axum::extract::Query(q): axum::extract::Query<HashMap<String, String>>,
) -> String {
    let prefix = q.get("prefix").cloned().unwrap_or_default();
    let contents: String = m
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(k, _)| k.starts_with(&prefix))
        .map(|(k, lm)| {
            format!(
                "<Contents><Key>{k}</Key><LastModified>{lm}</LastModified><Size>1</Size></Contents>"
            )
        })
        .collect();
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>test-bucket</Name>\
         <Prefix>{prefix}</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>\
         {contents}</ListBucketResult>"
    )
}

async fn mock_delete(
    axum::extract::State(m): axum::extract::State<MockBucket>,
    axum::extract::Path((_bucket, key)): axum::extract::Path<(String, String)>,
) -> axum::http::StatusCode {
    m.deletes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    m.objects.lock().unwrap().remove(&key);
    axum::http::StatusCode::NO_CONTENT
}

/// Start the mock holding `objects` (key, LastModified) and return it plus a
/// client pointed at it.
async fn mock_s3(objects: &[(&str, &str)]) -> (MockBucket, S3Client) {
    let m = MockBucket::default();
    for (k, lm) in objects {
        m.objects
            .lock()
            .unwrap()
            .insert(k.to_string(), lm.to_string());
    }
    let app = axum::Router::new()
        .route("/{bucket}", axum::routing::get(mock_list))
        .route("/{bucket}/", axum::routing::get(mock_list))
        .route("/{bucket}/{*key}", axum::routing::delete(mock_delete))
        .with_state(m.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (m, test_s3_client(&format!("http://{addr}")))
}

const OLD: &str = "2026-12-02T03:00:00.000Z";
const NEW: &str = "2026-12-02T04:00:00.000Z";

fn wipe_cutoff() -> chrono::DateTime<chrono::Utc> {
    t("2026-12-02T03:30:00Z")
}

/// The post-wipe guard counts only the objects older than the cutoff, and
/// only under the event's own prefix.
#[tokio::test]
async fn count_event_chunks_before_counts_only_old_objects_of_the_event() {
    let (_m, client) = mock_s3(&[
        ("c/ev/1.bin", OLD),
        ("c/ev/2.bin", OLD),
        ("c/ev/3.bin", OLD),
        ("c/ev/4.bin", NEW),
        ("c/ev-other/1.bin", OLD),
    ])
    .await;
    let n = client
        .count_event_chunks_before("c/ev", wipe_cutoff())
        .await
        .unwrap();
    assert_eq!(n, 3);
}

/// The pre-start wipe deletes the old objects, keeps the starting session's
/// chunks and other events, and reports how many it deleted.
#[tokio::test]
async fn delete_event_chunks_before_deletes_only_old_objects_and_counts_them() {
    let (m, client) = mock_s3(&[
        ("c/ev/1.bin", OLD),
        ("c/ev/2.bin", OLD),
        ("c/ev/3.bin", NEW),
        ("c/ev-other/1.bin", OLD),
    ])
    .await;
    let n = client
        .delete_event_chunks_before("c/ev", wipe_cutoff())
        .await
        .unwrap();
    assert_eq!(n, 2);
    assert_eq!(m.keys(), vec!["c/ev-other/1.bin", "c/ev/3.bin"]);
    assert_eq!(m.deletes.load(std::sync::atomic::Ordering::SeqCst), 2);
}

/// With no cutoff (the dashboard "Delete + Cleanup"), every object of the
/// event goes, new ones included.
#[tokio::test]
async fn delete_event_chunks_deletes_every_object_of_the_event() {
    let (m, client) = mock_s3(&[
        ("c/ev/1.bin", OLD),
        ("c/ev/2.bin", NEW),
        ("c/ev-other/1.bin", OLD),
    ])
    .await;
    assert_eq!(client.delete_event_chunks("c/ev").await.unwrap(), 2);
    assert_eq!(m.keys(), vec!["c/ev-other/1.bin"]);
}
