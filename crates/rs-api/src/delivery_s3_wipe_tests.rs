//! The real `S3Client` behind `EventChunkWiper` (#442), against a wiremock
//! S3 (ListObjectsV2 + DELETE): the trait methods must return what the S3
//! client counted and deleted, never a constant.

use super::*;
use rs_core::config::S3Config;
use rs_endpoint::s3::S3Client;
use wiremock::matchers::{method, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

const OLD: &str = "2026-12-02T03:00:00.000Z";
const NEW: &str = "2026-12-02T04:00:00.000Z";

fn cutoff() -> DateTime<Utc> {
    "2026-12-02T03:30:00Z".parse().unwrap()
}

fn client(server: &MockServer) -> S3Client {
    S3Client::new(&S3Config {
        bucket: "test-bucket".to_string(),
        region: "us-east-1".to_string(),
        endpoint: server.uri(),
        access_key_id: "key".to_string(),
        secret_access_key: "secret".to_string(),
    })
    .unwrap()
}

/// A ListObjectsV2 body holding `objects` (key, LastModified).
fn list_body(objects: &[(&str, &str)]) -> String {
    let contents: String = objects
        .iter()
        .map(|(k, lm)| {
            format!(
                "<Contents><Key>{k}</Key><LastModified>{lm}</LastModified><Size>1</Size></Contents>"
            )
        })
        .collect();
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>test-bucket</Name>\
         <MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
    )
}

fn list_mock(objects: &[(&str, &str)]) -> Mock {
    Mock::given(method("GET"))
        .and(path_regex(r"^/test-bucket/?$"))
        .respond_with(ResponseTemplate::new(200).set_body_string(list_body(objects)))
}

#[tokio::test]
async fn s3_wiper_counts_the_objects_older_than_the_cutoff() {
    let server = MockServer::start().await;
    list_mock(&[
        ("c/ev/1.bin", OLD),
        ("c/ev/2.bin", OLD),
        ("c/ev/3.bin", NEW),
    ])
    .mount(&server)
    .await;
    let s3 = client(&server);
    let n = EventChunkWiper::count_event_chunks(&s3, "c/ev", cutoff())
        .await
        .unwrap();
    assert_eq!(n, 2);
}

#[tokio::test]
async fn s3_wiper_deletes_the_old_objects_and_reports_how_many() {
    let server = MockServer::start().await;
    // First listing: two leftovers and one chunk of the starting session.
    list_mock(&[
        ("c/ev/1.bin", OLD),
        ("c/ev/2.bin", OLD),
        ("c/ev/3.bin", NEW),
    ])
    .up_to_n_times(1)
    .with_priority(1)
    .mount(&server)
    .await;
    // After the deletes only the new chunk is listed, so the loop ends.
    list_mock(&[("c/ev/3.bin", NEW)])
        .with_priority(2)
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path_regex(r"^/test-bucket/c/ev/[12]\.bin$"))
        .respond_with(ResponseTemplate::new(204))
        .expect(2)
        .mount(&server)
        .await;
    let s3 = client(&server);
    let n = EventChunkWiper::delete_event_chunks(&s3, "c/ev", cutoff())
        .await
        .unwrap();
    assert_eq!(n, 2);
    server.verify().await;
}
