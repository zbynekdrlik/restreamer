use super::*;

/// Streams from their `cdn` parts.
fn streams(cdns: &str) -> Vec<LiveStream> {
    let cdns: Vec<serde_json::Value> = serde_json::from_str(cdns).unwrap();
    cdns.into_iter()
        .map(|cdn| {
            serde_json::from_value(serde_json::json!({
                "id": "s", "snippet": {"title": "t"}, "status": {"streamStatus": "ready"}, "cdn": cdn
            }))
            .unwrap()
        })
        .collect()
}

fn one(resolution: &str, frame_rate: &str) -> Vec<LiveStream> {
    streams(&format!(
        r#"[{{"resolution":"variable","frameRate":"variable","ingestionInfo":{{"streamName":"other"}}}},
            {{"resolution":"{resolution}","frameRate":"{frame_rate}","ingestionInfo":{{"streamName":"key-a"}}}}]"#
    ))
}

#[test]
fn a_key_is_fixed_when_either_value_is_fixed() {
    let fixed = |s: &str| KeySetting::Fixed(s.to_string());
    assert_eq!(
        key_setting("key-a", &one("2160p", "30fps")),
        fixed("2160p 30fps")
    );
    assert_eq!(
        key_setting("key-a", &one("1080p", "variable")),
        fixed("1080p")
    );
    assert_eq!(
        key_setting("key-a", &one("variable", "60fps")),
        fixed("60fps")
    );
    assert_eq!(
        key_setting("key-a", &one("variable", "variable")),
        KeySetting::Variable
    );
}

#[test]
fn a_key_nobody_lists_is_unknown() {
    assert_eq!(
        key_setting("key-b", &one("2160p", "30fps")),
        KeySetting::Unknown
    );
    assert_eq!(key_setting("key-a", &[]), KeySetting::Unknown);
    // An empty key matches nothing, not even a stream without a name.
    let nameless = streams(
        r#"[{"resolution":"2160p","frameRate":"30fps","ingestionInfo":{"streamName":""}}]"#,
    );
    assert_eq!(key_setting("", &nameless), KeySetting::Unknown);
}

#[test]
fn a_stream_without_the_setting_is_unknown() {
    let bare = streams(r#"[{"ingestionInfo":{"streamName":"key-a"}}]"#);
    assert_eq!(key_setting("key-a", &bare), KeySetting::Unknown);
}

#[test]
fn only_a_known_fixed_key_stops_the_backup() {
    assert!(!backup_allowed(&KeySetting::Fixed("2160p 30fps".into())));
    assert!(backup_allowed(&KeySetting::Variable));
    assert!(backup_allowed(&KeySetting::Unknown));
}
