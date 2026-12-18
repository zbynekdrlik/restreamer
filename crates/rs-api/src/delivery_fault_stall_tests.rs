//! #469: the host relays an ingest STALL like a sever: LAN-only, CI event
//! only, audited with `fault: "stall"`, to the VPS stall route with the
//! asked length.

use super::*;

fn stall_target(event_id: i64, stall_ms: u64) -> SeverTarget {
    SeverTarget {
        stall_ms: Some(stall_ms),
        ..target(event_id, "backup")
    }
}

async fn stall_vps(stall_ms: u64, status: u16, body: serde_json::Value) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(VPS_STALL_PATH))
        .and(header("authorization", "Bearer vps-token"))
        .and(body_json(serde_json::json!({
            "alias": "e2e rtmp",
            "ingest": "backup",
            "stall_ms": stall_ms,
        })))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .expect(1)
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn a_stall_on_the_ci_event_reaches_the_vps_stall_route_and_is_audited() {
    let mut h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, CI_EVENT, "delivering").await;
    let answer = serde_json::json!({ "alias": "e2e rtmp", "ingest": "backup", "stall_ms": 14_000 });
    let server = stall_vps(14_000, 200, answer.clone()).await;

    let body = relay_sever(
        &h.state,
        &stall_target(event_id, 14_000),
        server.address().port(),
    )
    .await
    .expect("relayed");

    assert_eq!(body, answer);
    let row = the_audit_row(&mut h.audit_rx);
    assert_eq!(row.action, Action::FaultInjectionRequested);
    assert_eq!(row.detail["fault"], "stall");
    assert_eq!(row.detail["stall_ms"], 14_000);
    assert_eq!(row.detail["status"], 200);
}

#[tokio::test]
async fn a_stall_on_a_church_event_is_refused_without_calling_its_vps() {
    let mut h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, "Nedeľa 10:00", "delivering").await;
    let server = silent_vps().await;

    let (status, msg) = relay_sever(
        &h.state,
        &stall_target(event_id, 14_000),
        server.address().port(),
    )
    .await
    .expect_err("not the CI event");

    assert_eq!(status, StatusCode::CONFLICT);
    assert!(msg.starts_with("fault_injection_disabled"), "{msg}");
    assert_eq!(the_audit_row(&mut h.audit_rx).detail["fault"], "stall");
}

#[tokio::test]
async fn a_vps_refusal_of_a_stall_passes_through() {
    let h = host("enforce").await;
    let event_id = event_with_delivery(&h.state, CI_EVENT, "delivering").await;
    let server = stall_vps(999, 400, serde_json::json!({ "error": "bad_stall_ms" })).await;

    let (status, msg) = relay_sever(
        &h.state,
        &stall_target(event_id, 999),
        server.address().port(),
    )
    .await
    .expect_err("refused by the VPS");

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(msg.contains("bad_stall_ms"), "{msg}");
}

fn stall_request(event_id: i64) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/api/v1/delivery/fault/stall-ingest")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::json!({
                "event_id": event_id,
                "alias": "e2e rtmp",
                "ingest": "backup",
                "stall_ms": 14_000,
            })
            .to_string(),
        ))
        .unwrap()
}

#[tokio::test]
async fn the_stall_route_refuses_anything_but_the_lan() {
    let mut h = host("log_only").await;
    let mut tunneled = stall_request(9);
    tunneled
        .headers_mut()
        .insert("cf-connecting-ip", "203.0.113.7".parse().unwrap());
    let (status, body) = send(&h.state, tunneled).await;
    assert_eq!((status, body.as_str()), (StatusCode::FORBIDDEN, "lan_only"));
    assert!(
        h.audit_rx.try_recv().is_err(),
        "a refused origin is not relayed"
    );

    let mut lan = stall_request(9);
    lan.extensions_mut()
        .insert(ConnectInfo("10.77.9.5:5000".parse::<SocketAddr>().unwrap()));
    let (status, _) = send(&h.state, lan).await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "a LAN peer reaches the relay"
    );
    let row = the_audit_row(&mut h.audit_rx);
    assert_eq!(row.detail["requester"], "delivery-api:10.77.9.5:5000");
    assert_eq!(row.detail["fault"], "stall");
    assert_eq!(row.detail["stall_ms"], 14_000);
}
