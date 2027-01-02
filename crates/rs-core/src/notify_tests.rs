//! Tests for `notify.rs`. Loaded via `#[cfg(test)] #[path = "notify_tests.rs"] mod tests;`
//! to keep the production file under the 1000-line CI gate.

use super::*;
use crate::audit::{Severity, Source};
use serde_json::Value;

fn row(action: Action) -> AuditRow {
    AuditRow {
        severity: Severity::Warn,
        source: Source::System,
        event_id: None,
        instance_id: None,
        endpoint: None,
        action,
        detail: serde_json::json!({}),
        ts_override: None,
    }
}

#[test]
fn is_e2e_event_name_matches_ci_events_only() {
    // The two CI events ci.yml creates (contract with #311).
    assert!(is_e2e_event_name("E2E-Test"));
    assert!(is_e2e_event_name("E2E-FB-Test"));
    // Any future E2E-prefixed CI event is covered.
    assert!(is_e2e_event_name("E2E-Whatever"));
    // Real operator events are not.
    assert!(!is_e2e_event_name("Nedeľná bohoslužba"));
    assert!(!is_e2e_event_name("Sunday E2E recap")); // "E2E" mid-name, not a CI event
    assert!(!is_e2e_event_name(""));
}

#[test]
fn is_outage_relevant_gates_the_name_lookup() {
    let n = OutageNotifier::from_config(&NotificationsConfig {
        discord_webhook_url: "http://unused".to_string(),
        ..Default::default()
    })
    .unwrap();
    // The writer resolves the event name for these to drive #311 suppression.
    assert!(n.is_outage_relevant(&row(Action::RescueActivated)));
    assert!(n.is_outage_relevant(&row(Action::RescueRecovered)));
    assert!(n.is_outage_relevant(&row(Action::DeliveryStopped)));
    // For everything else it skips the DB lookup entirely.
    assert!(!n.is_outage_relevant(&row(Action::ConfigChanged)));
    assert!(!n.is_outage_relevant(&row(Action::DiskCachePushSample)));
}

#[test]
fn from_config_disabled_when_empty_enabled_when_set() {
    // Nothing set (blank-but-present webhook) -> disabled.
    let empty = NotificationsConfig {
        discord_webhook_url: "   ".to_string(),
        ..Default::default()
    };
    assert!(OutageNotifier::from_config(&empty).is_none());

    // Webhook only -> webhook sink.
    let set = NotificationsConfig {
        discord_webhook_url: "https://discord.example/webhook/abc".to_string(),
        ..Default::default()
    };
    let n = OutageNotifier::from_config(&set).expect("webhook enables");
    assert!(matches!(n.sink, AlertSink::Webhook { .. }));
}

#[test]
fn from_config_bot_mode_when_both_bot_fields_set() {
    let cfg = NotificationsConfig {
        discord_bot_token: "  tok-123  ".to_string(),
        discord_channel_id: "  1373592666733940816 ".to_string(),
        ..Default::default()
    };
    let n = OutageNotifier::from_config(&cfg).expect("bot fields enable");
    // Whitespace is trimmed off both fields.
    assert_eq!(
        n.sink,
        AlertSink::Bot {
            token: "tok-123".to_string(),
            channel_id: "1373592666733940816".to_string(),
        }
    );
}

#[test]
fn from_config_bot_needs_both_fields() {
    // Token without channel -> not bot mode (and no webhook) -> disabled.
    let token_only = NotificationsConfig {
        discord_bot_token: "tok-123".to_string(),
        ..Default::default()
    };
    assert!(OutageNotifier::from_config(&token_only).is_none());
    // Channel without token -> disabled.
    let channel_only = NotificationsConfig {
        discord_channel_id: "123".to_string(),
        ..Default::default()
    };
    assert!(OutageNotifier::from_config(&channel_only).is_none());
}

#[test]
fn from_config_bot_wins_when_both_bot_and_webhook_set() {
    let cfg = NotificationsConfig {
        discord_webhook_url: "https://discord.example/webhook/abc".to_string(),
        discord_bot_token: "tok-123".to_string(),
        discord_channel_id: "1373592666733940816".to_string(),
    };
    let n = OutageNotifier::from_config(&cfg).expect("enabled");
    assert!(
        matches!(n.sink, AlertSink::Bot { .. }),
        "bot mode must win over webhook when both are set"
    );
}

/// Drive `post_alert` against a one-shot mock HTTP server (mocking the
/// external Discord webhook is allowed) and assert it POSTs the expected
/// JSON body.
#[tokio::test]
async fn post_alert_posts_json_content_to_webhook() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<String>();

    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let mut data: Vec<u8> = Vec::new();
        loop {
            let n = sock.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            data.extend_from_slice(&buf[..n]);
            let s = String::from_utf8_lossy(&data);
            if let Some(hdr_end) = s.find("\r\n\r\n") {
                let content_len = s
                    .lines()
                    .find_map(|l| {
                        let ll = l.to_ascii_lowercase();
                        ll.strip_prefix("content-length:")
                            .and_then(|v| v.trim().parse::<usize>().ok())
                    })
                    .unwrap_or(0);
                if data.len() >= hdr_end + 4 + content_len {
                    break;
                }
            }
        }
        // Minimal success response (Discord returns 204 No Content).
        sock.write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .await
            .unwrap();
        let s = String::from_utf8_lossy(&data).to_string();
        let body = s.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
        let _ = tx.send(body);
    });

    let client = reqwest::Client::new();
    let alert = DiscordAlert {
        content: "TEST výpadok".to_string(),
    };
    post_alert(&client, &format!("http://{addr}/webhook"), &alert)
        .await
        .unwrap();

    let body = rx.await.unwrap();
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["content"], "TEST výpadok");
}

/// Drive `post_alert_bot` against a one-shot mock HTTP server and assert it
/// POSTs to `channels/{id}/messages` with the `Authorization: Bot <token>`
/// header and the `{"content": ...}` JSON body (#306). Captures the FULL raw
/// request (request line + headers + body).
#[tokio::test]
async fn post_alert_bot_posts_to_channel_with_bot_auth() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<String>();

    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 4096];
        let mut data: Vec<u8> = Vec::new();
        loop {
            let n = sock.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            data.extend_from_slice(&buf[..n]);
            let s = String::from_utf8_lossy(&data);
            if let Some(hdr_end) = s.find("\r\n\r\n") {
                let content_len = s
                    .lines()
                    .find_map(|l| {
                        let ll = l.to_ascii_lowercase();
                        ll.strip_prefix("content-length:")
                            .and_then(|v| v.trim().parse::<usize>().ok())
                    })
                    .unwrap_or(0);
                if data.len() >= hdr_end + 4 + content_len {
                    break;
                }
            }
        }
        sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        let _ = tx.send(String::from_utf8_lossy(&data).to_string());
    });

    let client = reqwest::Client::new();
    let alert = DiscordAlert {
        content: "TEST výpadok".to_string(),
    };
    post_alert_bot(
        &client,
        &format!("http://{addr}"),
        "1373592666733940816",
        "tok-secret",
        &alert,
    )
    .await
    .unwrap();

    let raw = rx.await.unwrap();
    // Request targets the thread-as-channel messages endpoint.
    assert!(
        raw.starts_with("POST /channels/1373592666733940816/messages "),
        "unexpected request line in:\n{raw}"
    );
    // Bot-token authorization header is present (case-insensitive header name).
    let has_bot_auth = raw.lines().any(|l| {
        l.to_ascii_lowercase().starts_with("authorization:") && l.contains("Bot tok-secret")
    });
    assert!(
        has_bot_auth,
        "missing 'Authorization: Bot <token>' in:\n{raw}"
    );
    // Body carries the alert content as JSON.
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or("");
    let v: Value = serde_json::from_str(body).unwrap();
    assert_eq!(v["content"], "TEST výpadok");
}
