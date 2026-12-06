//! #446: the awaited audit send (`record_awaited`): never dropped on a full
//! channel, never stalls its caller past the budget.

use super::*;

/// #446: an Info row the auto-stop decides on waits for room instead.
#[tokio::test]
async fn record_awaited_keeps_info_on_full_channel() {
    let (tx, mut rx) = mpsc::channel::<AuditRow>(1);
    let row = |action| AuditRow {
        severity: Severity::Info,
        source: Source::Delivery,
        event_id: None,
        instance_id: None,
        endpoint: None,
        action,
        detail: serde_json::json!({}),
        ts_override: None,
    };
    record(&tx, row(Action::RestreamerStarted));
    let (sent, first) = tokio::join!(record_awaited(&tx, row(Action::SourceResumed)), rx.recv());
    assert!(sent.is_ok());
    assert_eq!(first.unwrap().action, Action::RestreamerStarted);
    assert_eq!(rx.recv().await.unwrap().action, Action::SourceResumed);
    drop(rx);
    assert!(
        record_awaited(&tx, row(Action::SourceResumed))
            .await
            .is_err()
    );
}

/// #446: a stalled audit writer must not stall the caller: the awaited
/// send gives up after its budget and reports an error.
#[tokio::test]
async fn record_awaited_gives_up_when_the_writer_is_stalled() {
    let (tx, _rx) = mpsc::channel::<AuditRow>(1);
    let row = |action| AuditRow {
        severity: Severity::Info,
        source: Source::Delivery,
        event_id: None,
        instance_id: None,
        endpoint: None,
        action,
        detail: serde_json::json!({}),
        ts_override: None,
    };
    record(&tx, row(Action::RestreamerStarted));
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        record_awaited_within(
            &tx,
            row(Action::SourceResumed),
            std::time::Duration::from_millis(50),
        ),
    )
    .await;
    let sent = outcome.expect("the awaited send must give up within its budget");
    assert!(sent.is_err(), "a send that never got room must be an error");
}
