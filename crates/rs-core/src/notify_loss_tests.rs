//! #493: Discord gets a lost broadcast and its return, once each, and nothing
//! else.

use super::*;
use crate::audit::{Severity, Source};
use serde_json::json;

const EVENT: Option<&str> = Some("SNV-stream-2027-01-03");

fn row(action: Action, endpoint: Option<&str>) -> AuditRow {
    AuditRow {
        severity: Severity::Warn,
        source: Source::Vps,
        event_id: Some(1),
        instance_id: Some(1),
        endpoint: endpoint.map(str::to_owned),
        action,
        detail: json!({}),
        ts_override: None,
    }
}

/// The row `rs-delivery` writes when an output runs out of the broadcast.
fn lost(endpoint: &str, fast: bool) -> AuditRow {
    AuditRow {
        detail: json!({ "stalled_at_chunk_id": 41, "clip": false, "fast": fast }),
        ..row(Action::RescueActivated, Some(endpoint))
    }
}

fn back(endpoint: &str) -> AuditRow {
    AuditRow {
        detail: json!({ "gap_secs": 137 }),
        ..row(Action::RescueRecovered, Some(endpoint))
    }
}

fn notifier(url: &str) -> OutageNotifier {
    OutageNotifier::from_config(&NotificationsConfig {
        discord_webhook_url: url.to_owned(),
        ..Default::default()
    })
    .unwrap()
}

/// What the owner reads after these rows of one event.
fn messages(n: &mut OutageNotifier, rows: &[AuditRow]) -> Vec<String> {
    rows.iter()
        .filter_map(|r| n.observe(r, EVENT))
        .map(|a| a.content)
        .collect()
}

/// Nothing is said, and the notifier stands as if no loss had been told: the
/// next one is told.
fn assert_ready_for_the_next_loss(n: &mut OutageNotifier) {
    let next = messages(n, &[lost("next", false)]);
    assert_eq!(next.len(), 1, "the next loss must be told, got {next:?}");
}

#[test]
fn an_outage_of_several_outputs_is_one_message_and_one_when_it_is_back() {
    let mut n = notifier("http://unused");
    let out = messages(
        &mut n,
        &[
            lost("YT NLCH 4K", false),
            lost("YT NLW 4k", false),
            lost("FB-NewLevel", false),
        ],
    );
    assert_eq!(out.len(), 1, "{out:?}");
    assert!(out[0].contains("SNV-stream-2027-01-03"), "{}", out[0]);
    assert!(out[0].contains("YT NLCH 4K"), "{}", out[0]);

    // It is back when all of it is back.
    let still = messages(&mut n, &[back("YT NLCH 4K"), back("FB-NewLevel")]);
    assert_eq!(still, Vec::<String>::new());
    let over = messages(&mut n, &[back("YT NLW 4k")]);
    assert_eq!(over.len(), 1, "{over:?}");
    assert!(over[0].contains("SNV-stream-2027-01-03"), "{}", over[0]);
    assert_ne!(over[0], out[0]);
    assert_ready_for_the_next_loss(&mut n);
}

/// Every "Výpadok potvrdený" of SNV's real events from October to December
/// 2026 was the control output, while the broadcast itself played on.
#[test]
fn a_fast_output_without_a_buffer_is_no_lost_broadcast() {
    let mut n = notifier("http://unused");
    let said = messages(
        &mut n,
        &[
            lost("Control stream Kiko", true),
            back("Control stream Kiko"),
        ],
    );
    assert_eq!(said, Vec::<String>::new());
    assert_ready_for_the_next_loss(&mut n);
}

/// The owner, 31.12.2026: no states, no results, no "is fine again". These
/// kinds stay audit rows, for the dashboard.
#[test]
fn nothing_else_reaches_discord() {
    let mut n = notifier("http://unused");
    for action in [
        Action::LongStreamWarning,
        Action::HostInternetUnreachable,
        Action::HostInternetRecovered,
        Action::VpsUnreachable,
        Action::VpsReachable,
        Action::S3UploadFailed,
        Action::IngestSkewDetected,
        Action::IngestSkewRecovered,
        Action::AvInvariantViolated,
        Action::AvInvariantRestored,
        Action::FailedDeliveryTornDown,
        Action::DeliveryAutoStoppedAfterSourceEnd,
        Action::EndpointRtmpPushDied,
        Action::EndpointDeadTarget,
        Action::OutputJump,
        Action::EventStarted,
        Action::EventStopped,
        Action::SourceResumed,
        Action::FaultInjected,
        Action::FaultInjectionRequested,
    ] {
        for endpoint in [None, Some("YT NLCH 4K")] {
            let said = n.observe(&row(action, endpoint), EVENT);
            assert_eq!(said, None, "{action:?} on {endpoint:?}");
        }
    }
}

/// An output whose loss has no recovery (it was taken out, made anew or the
/// source ended for good) must not hold the loss open: the next one would
/// never be told.
#[test]
fn a_loss_that_ends_without_a_recovery_ends_silently() {
    for end in [
        Action::EndpointRemoved,
        Action::EndpointAdded,
        Action::EndpointStartChunkUpdated,
        Action::EndpointSourceEnded,
    ] {
        let mut n = notifier("http://unused");
        assert_eq!(messages(&mut n, &[lost("YT", false)]).len(), 1);
        let other = messages(&mut n, &[row(end, Some("FB")), lost("YT", false)]);
        assert_eq!(other, Vec::<String>::new(), "{end:?} of another output");
        let said = messages(&mut n, &[row(end, Some("YT"))]);
        assert_eq!(said, Vec::<String>::new(), "{end:?}");
        assert_ready_for_the_next_loss(&mut n);
    }
    for end in [Action::DeliveryStopped, Action::VpsDeleted] {
        let mut n = notifier("http://unused");
        let rows = [lost("YT", false), lost("FB", false), back("FB")];
        assert_eq!(messages(&mut n, &rows).len(), 1);
        let said = messages(&mut n, &[row(end, None), back("YT")]);
        assert_eq!(said, Vec::<String>::new(), "{end:?}");
        assert_ready_for_the_next_loss(&mut n);
    }
}

/// The broadcast is back on one output and the operator took the other out:
/// nothing is lost any more, and the owner was told that it is.
#[test]
fn a_told_loss_is_over_when_its_last_output_is_taken_out() {
    let mut n = notifier("http://unused");
    let rows = [lost("YT", false), lost("FB", false), back("YT")];
    assert_eq!(messages(&mut n, &rows).len(), 1);
    let over = messages(&mut n, &[row(Action::EndpointRemoved, Some("FB"))]);
    assert_eq!(over.len(), 1, "{over:?}");
    // Only once, and not remembered for the next loss.
    let rows = [
        row(Action::EndpointAdded, Some("FB")),
        lost("FB", false),
        row(Action::EndpointRemoved, Some("FB")),
    ];
    assert_eq!(messages(&mut n, &rows).len(), 1);
}

#[test]
fn a_return_nobody_was_told_the_loss_of_is_silent() {
    let mut n = notifier("http://unused");
    assert_eq!(messages(&mut n, &[back("YT")]), Vec::<String>::new());
    assert_eq!(messages(&mut n, &[lost("YT", false)]).len(), 1);
    assert_eq!(messages(&mut n, &[back("FB")]), Vec::<String>::new());
    assert_eq!(messages(&mut n, &[back("YT")]).len(), 1);
}

/// #311: the outages the CI makes on its own events say nothing, and they
/// neither open nor close a real one.
#[test]
fn an_event_of_the_ci_is_silent() {
    let mut n = notifier("http://unused");
    for name in ["E2E-Test", "E2E-FB-Test"] {
        assert_eq!(n.observe(&lost("YT", false), Some(name)), None);
    }
    assert_eq!(messages(&mut n, &[lost("YT", false)]).len(), 1);
    for r in [back("YT"), row(Action::DeliveryStopped, None)] {
        assert_eq!(n.observe(&r, Some("E2E-Test")), None);
    }
    assert_eq!(messages(&mut n, &[back("YT")]).len(), 1);
}

/// A name that cannot be read must not swallow a loss.
#[test]
fn a_loss_of_an_event_without_a_name_is_told() {
    let mut n = notifier("http://unused");
    let told = n.observe(&lost("YT", false), None).unwrap().content;
    assert!(told.contains("YT"), "{told}");
    assert!(!told.contains("()"), "{told}");
}

/// A mock of Discord that hands out the text of every POST.
async fn discord() -> (String, tokio::sync::mpsc::UnboundedReceiver<String>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/webhook", listener.local_addr().unwrap());
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let (mut data, mut buf) = (Vec::new(), [0u8; 4096]);
            let content = loop {
                let n = sock.read(&mut buf).await.unwrap();
                data.extend_from_slice(&buf[..n]);
                let body = String::from_utf8_lossy(&data);
                let body = body.split_once("\r\n\r\n").map_or("", |(_, b)| b);
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(body) {
                    break v["content"].as_str().unwrap().to_owned();
                }
                assert!(n > 0, "the request ended without its JSON");
            };
            let ok = b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n";
            sock.write_all(ok).await.unwrap();
            tx.send(content).unwrap();
        }
    });
    (url, rx)
}

/// The whole way, from the audit rows of a service to Discord.
#[tokio::test]
async fn a_service_with_an_outage_posts_two_messages() {
    let (url, mut posted) = discord().await;
    let pool = crate::db::create_memory_pool().await.unwrap();
    crate::db::run_migrations(&pool).await.unwrap();
    let event = crate::db::create_streaming_event(&pool, "SNV-stream-2027-01-03")
        .await
        .unwrap();
    let (ws_tx, _ws_rx) = tokio::sync::broadcast::channel(64);
    let (audit_tx, audit_rx) = tokio::sync::mpsc::channel(64);
    let writer = tokio::spawn(crate::audit::audit_writer_task(
        pool,
        ws_tx,
        audit_rx,
        Some(notifier(&url)),
    ));
    let send = async |rows: Vec<AuditRow>| {
        for r in rows {
            let event_id = Some(event);
            audit_tx.send(AuditRow { event_id, ..r }).await.unwrap();
        }
    };
    let wait = std::time::Duration::from_secs(10);

    send(vec![
        lost("Control stream Kiko", true),
        back("Control stream Kiko"),
        row(Action::LongStreamWarning, None),
        lost("YT NLCH 4K", false),
        lost("FB-NewLevel", false),
    ])
    .await;
    let first = tokio::time::timeout(wait, posted.recv()).await.unwrap();
    assert!(first.unwrap().contains("YT NLCH 4K"));

    send(vec![
        back("YT NLCH 4K"),
        back("FB-NewLevel"),
        row(Action::HostInternetRecovered, None),
        row(Action::EndpointSourceEnded, Some("YT NLCH 4K")),
        row(Action::DeliveryStopped, None),
    ])
    .await;
    let second = tokio::time::timeout(wait, posted.recv()).await.unwrap();
    assert!(second.unwrap().contains("SNV-stream-2027-01-03"));

    drop(audit_tx);
    writer.await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(posted.try_recv().ok(), None, "a third message");
}
