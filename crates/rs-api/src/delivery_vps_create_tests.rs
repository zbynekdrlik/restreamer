//! #441: a Hetzner location without capacity (412 placement) falls back to
//! the next location; the audit table names every failed location and the
//! one used. Only the Hetzner HTTP API is mocked (wiremock).

use super::*;
use wiremock::matchers::{body_partial_json, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn server_body(id: i64, name: &str) -> serde_json::Value {
    serde_json::json!({ "server": {
        "id": id,
        "name": name,
        "status": "initializing",
        "public_net": {"ipv4": {"ip": "192.0.2.41"}},
        "server_type": {"name": "cpx22"},
        "created": "2026-11-29T01:20:00+00:00",
        "labels": {}
    }})
}

fn placement_412() -> ResponseTemplate {
    ResponseTemplate::new(412).set_body_json(serde_json::json!({
        "error": {"code": "resource_unavailable", "message": "error during placement"}
    }))
}

fn hz(location: &str, fallbacks: &[&str]) -> rs_core::config::HetznerConfig {
    rs_core::config::HetznerConfig {
        location: location.to_string(),
        fallback_locations: fallbacks.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    }
}

fn request<'a>(keys: &'a [String]) -> VpsCreateRequest<'a> {
    VpsCreateRequest {
        name: "rs-delivery-evt441",
        server_type: "cpx22",
        server_type_source: "auto",
        image: "12345",
        ssh_keys: keys,
        user_data: "#cloud-config\n",
        labels: HashMap::new(),
    }
}

async fn posted_locations(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .filter(|r| r.method.as_str() == "POST")
        .map(|r| {
            let v: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
            v["location"].as_str().unwrap_or_default().to_string()
        })
        .collect()
}

fn drain(rx: &mut mpsc::Receiver<AuditRow>) -> Vec<AuditRow> {
    let mut rows = Vec::new();
    while let Ok(r) = rx.try_recv() {
        rows.push(r);
    }
    rows
}

/// The 29.11. shape: fsn1 answers 412 placement, nbg1 creates the VPS.
#[tokio::test]
async fn a_placement_failure_in_the_first_location_creates_the_vps_in_the_next() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/servers"))
        .and(body_partial_json(serde_json::json!({"location": "fsn1"})))
        .respond_with(placement_412())
        .mount(&mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/servers"))
        .and(body_partial_json(serde_json::json!({"location": "nbg1"})))
        .respond_with(
            ResponseTemplate::new(201).set_body_json(server_body(4411, "rs-delivery-evt441")),
        )
        .mount(&mock)
        .await;
    let client = HetznerClient::with_base_url("tok", &mock.uri())
        .with_retry(2, std::time::Duration::from_millis(1));
    let (tx, mut rx) = mpsc::channel(64);
    let keys = vec!["restreamer".to_string()];

    let (server, location) = create_delivery_server(
        &client,
        &hz("fsn1", &["nbg1", "fsn1", "hel1"]),
        Some(&tx),
        441,
        request(&keys),
    )
    .await
    .expect("the VPS is created in the fallback location");

    assert_eq!(server.id, 4411);
    assert_eq!(location, "nbg1");
    assert_eq!(posted_locations(&mock).await, ["fsn1", "nbg1"]);

    let rows = drain(&mut rx);
    let unavailable: Vec<_> = rows
        .iter()
        .filter(|r| r.action == Action::VpsLocationUnavailable)
        .collect();
    assert_eq!(unavailable.len(), 1, "{rows:?}");
    assert_eq!(unavailable[0].detail["location"], "fsn1");
    assert!(
        unavailable[0].detail["error"]
            .as_str()
            .unwrap_or_default()
            .contains("error during placement"),
        "{:?}",
        unavailable[0].detail
    );
    let creating: Vec<_> = rows
        .iter()
        .filter(|r| r.action == Action::VpsCreating)
        .collect();
    assert_eq!(creating.len(), 1, "{rows:?}");
    assert_eq!(
        creating[0].detail["datacenter"], "nbg1",
        "the location used"
    );
    assert!(rows.iter().all(|r| r.action != Action::VpsCreateFailed));
}

/// The server type is not offered in the first location (Hetzner 422
/// unsupported location): the create moves on, like on a 412 placement.
#[tokio::test]
async fn an_unsupported_location_for_the_server_type_moves_to_the_next() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/servers"))
        .and(body_partial_json(serde_json::json!({"location": "fsn1"})))
        .respond_with(ResponseTemplate::new(422).set_body_json(serde_json::json!({
            "error": {
                "code": "unsupported_location_for_server_type",
                "message": "unsupported location for server type"
            }
        })))
        .mount(&mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/servers"))
        .and(body_partial_json(serde_json::json!({"location": "nbg1"})))
        .respond_with(
            ResponseTemplate::new(201).set_body_json(server_body(4412, "rs-delivery-evt441")),
        )
        .mount(&mock)
        .await;
    let client = HetznerClient::with_base_url("tok", &mock.uri())
        .with_retry(2, std::time::Duration::from_millis(1));
    let (tx, mut rx) = mpsc::channel(64);
    let keys = vec!["restreamer".to_string()];

    let (server, location) = create_delivery_server(
        &client,
        &hz("fsn1", &["nbg1"]),
        Some(&tx),
        441,
        request(&keys),
    )
    .await
    .expect("the VPS is created in the next location");

    assert_eq!(server.id, 4412);
    assert_eq!(location, "nbg1");
    assert_eq!(posted_locations(&mock).await, ["fsn1", "nbg1"]);
    let rows = drain(&mut rx);
    assert!(
        rows.iter()
            .any(|r| r.action == Action::VpsLocationUnavailable && r.detail["location"] == "fsn1"),
        "{rows:?}"
    );
}

/// Every location without capacity: the create fails and the audit table
/// names each location and the final failure.
#[tokio::test]
async fn no_capacity_anywhere_fails_with_one_row_per_location() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/servers"))
        .respond_with(placement_412())
        .mount(&mock)
        .await;
    let client = HetznerClient::with_base_url("tok", &mock.uri())
        .with_retry(2, std::time::Duration::from_millis(1));
    let (tx, mut rx) = mpsc::channel(64);
    let keys = vec!["restreamer".to_string()];

    let err = create_delivery_server(
        &client,
        &hz("fsn1", &["nbg1", "hel1"]),
        Some(&tx),
        441,
        request(&keys),
    )
    .await
    .expect_err("no location has capacity");

    assert!(err.to_string().contains("412"), "{err}");
    assert_eq!(posted_locations(&mock).await, ["fsn1", "nbg1", "hel1"]);
    let rows = drain(&mut rx);
    let failed_locations: Vec<_> = rows
        .iter()
        .filter(|r| r.action == Action::VpsLocationUnavailable)
        .map(|r| {
            r.detail["location"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    assert_eq!(failed_locations, ["fsn1", "nbg1", "hel1"]);
    let failed: Vec<_> = rows
        .iter()
        .filter(|r| r.action == Action::VpsCreateFailed)
        .collect();
    assert_eq!(failed.len(), 1, "{rows:?}");
    assert_eq!(failed[0].severity, Severity::Error);
    assert!(rows.iter().all(|r| r.action != Action::VpsCreating));
}

/// A permanent error that is not about capacity (a bad token) is never
/// retried in another location.
#[tokio::test]
async fn a_bad_token_is_not_tried_in_other_locations() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/servers"))
        .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
            "error": {"code": "unauthorized", "message": "unable to authenticate"}
        })))
        .mount(&mock)
        .await;
    let client = HetznerClient::with_base_url("tok", &mock.uri())
        .with_retry(2, std::time::Duration::from_millis(1));
    let (tx, mut rx) = mpsc::channel(64);
    let keys = vec!["restreamer".to_string()];

    create_delivery_server(
        &client,
        &hz("fsn1", &["nbg1", "hel1"]),
        Some(&tx),
        441,
        request(&keys),
    )
    .await
    .expect_err("a bad token fails");

    assert_eq!(posted_locations(&mock).await, ["fsn1"]);
    let rows = drain(&mut rx);
    assert!(
        rows.iter()
            .all(|r| r.action != Action::VpsLocationUnavailable)
    );
    assert_eq!(
        rows.iter()
            .filter(|r| r.action == Action::VpsCreateFailed)
            .count(),
        1,
        "{rows:?}"
    );
}
