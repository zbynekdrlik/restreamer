//! #488: the alerts name the application that sends the program in the house.

use super::*;
use crate::audit::{Severity, Source};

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

/// #488: a house whose program comes from streamer reads about streamer,
/// never about OBS; a text that names no application stays the same.
#[test]
fn a_house_with_streamer_reads_about_streamer() {
    let streamer = |action| build_alert(BroadcastApp::Streamer, action, &row(action)).content;
    let obs = |action| build_alert(BroadcastApp::Obs, action, &row(action)).content;
    for action in [
        Action::IngestSkewDetected,
        Action::IngestSkewRecovered,
        Action::DeliveryAutoStoppedAfterSourceEnd,
    ] {
        assert!(obs(action).contains("OBS"), "{}", obs(action));
        let text = streamer(action);
        assert!(text.contains("streamer"), "{text}");
        assert!(!text.contains("OBS"), "{text}");
    }
    let same = Action::VpsUnreachable;
    assert_eq!(streamer(same), obs(same));
    assert!(!obs(same).contains("OBS"));
}

#[test]
fn the_notifier_names_the_application_of_the_settings() {
    let cfg = NotificationsConfig {
        discord_webhook_url: "https://discord.example/x".into(),
        ..Default::default()
    };
    let skew = row(Action::IngestSkewDetected);
    let mut n = OutageNotifier::from_config(&cfg).unwrap();
    assert!(n.observe(&skew, None).unwrap().content.contains("z OBS"));

    // The settings change it while it runs.
    let live = LiveConfig::default();
    let mut n = OutageNotifier::from_config(&cfg)
        .unwrap()
        .naming(live.clone());
    let mut streamer = crate::config::Config::for_testing();
    streamer.broadcast.app = BroadcastApp::Streamer;
    *live.write().unwrap() = std::sync::Arc::new(streamer);
    let alert = n.observe(&skew, None).unwrap();
    assert!(alert.content.contains("zo streamera"), "{}", alert.content);
}
