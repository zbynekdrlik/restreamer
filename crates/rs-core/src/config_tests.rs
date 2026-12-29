use super::*;
use serial_test::serial;

#[test]
fn config_serde_roundtrip() {
    let config = Config::for_testing();
    let json = serde_json::to_string_pretty(&config).unwrap();
    let parsed: Config = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed.client_uuid, config.client_uuid);
    assert_eq!(parsed.s3.bucket, config.s3.bucket);
    assert_eq!(parsed.inpoint.rtmp_port, config.inpoint.rtmp_port);
    assert_eq!(parsed.api.port, config.api.port);
    assert_eq!(parsed.hetzner.location, "fsn1");
    assert_eq!(parsed.delivery.delivery_delay_secs, 120);
}

#[test]
fn config_defaults() {
    let json = r#"{
        "client_uuid": "abc",
        "s3": {
            "bucket": "b",
            "region": "r",
            "endpoint": "e",
            "access_key_id": "k",
            "secret_access_key": "s"
        }
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    assert_eq!(config.inpoint.rtmp_port, 1234);
    assert_eq!(config.inpoint.chunk_duration_ms, 1000);
    assert_eq!(config.api.port, 8910);
    assert_eq!(config.api.bind, "127.0.0.1");
    // #353: default is empty = "auto" (size by endpoint count). A real type
    // here would make the override always-on and defeat the tiering.
    assert_eq!(config.hetzner.server_type_override, "");
    assert_eq!(config.delivery.delivery_delay_secs, 120);
    assert_eq!(config.inpoint.chunk_format, "flv");
    assert!(config.obs.enabled);
    assert_eq!(config.obs.ws_url, "ws://127.0.0.1:4455");
    assert!(config.obs.ws_password.is_empty());
}

#[test]
fn stale_default_server_type_key_is_ignored_not_forced_as_override() {
    // #353 regression: every pre-#353 box has the DEAD `default_server_type`
    // field persisted with a real value (install.ps1 wrote "cx23"; a patched
    // config carries "cpx22"). That value was NEVER an operator choice.
    // Renaming the live field to `server_type_override` must make the stale
    // key inert (serde drops unknown fields), so the box resolves to AUTO
    // tiering — NOT a forced cpx22 that silently downgrades 3+-endpoint
    // events. If the field were still read under the old name, this would
    // deserialize "cpx22" into the override and fail.
    let json = r#"{
        "client_uuid": "x",
        "hetzner": { "api_token": "", "default_server_type": "cpx22" },
        "s3": {
            "bucket": "b", "region": "r",
            "endpoint": "e", "access_key_id": "k", "secret_access_key": "s"
        }
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    assert_eq!(
        config.hetzner.server_type_override, "",
        "a stale `default_server_type` value must NOT become an active override"
    );
}

#[test]
fn config_save_and_load() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let config = Config::for_testing();
    config.save(&path).unwrap();
    let loaded = Config::load(&path).unwrap();
    assert_eq!(loaded.s3.bucket, config.s3.bucket);
    assert_eq!(loaded.hetzner.location, config.hetzner.location);
    assert_eq!(
        loaded.inpoint.chunk_duration_ms,
        config.inpoint.chunk_duration_ms
    );
}

#[serial]
#[test]
fn env_overrides() {
    // SAFETY: This test runs in isolation; env var mutation is acceptable.
    unsafe {
        std::env::set_var("RESTREAMER_CLIENT_UUID", "env-uuid");
        std::env::set_var("RESTREAMER_RTMP_PORT", "5678");
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let config = Config::for_testing();
    config.save(&path).unwrap();
    let loaded = Config::load(&path).unwrap();
    assert_eq!(loaded.client_uuid, "env-uuid");
    assert_eq!(loaded.inpoint.rtmp_port, 5678);
    // SAFETY: Cleaning up env vars set by this test.
    unsafe {
        std::env::remove_var("RESTREAMER_CLIENT_UUID");
        std::env::remove_var("RESTREAMER_RTMP_PORT");
    }
}

/// #166: CI and prod switch FB ingest monitoring on through the environment.
/// "1" and any-case "true" enable it; anything else disables it, even when
/// config.json had it on.
#[serial]
#[test]
fn fb_enabled_env_override_accepts_1_and_true_only() {
    for (value, expected) in [
        ("1", true),
        ("true", true),
        ("TRUE", true),
        ("0", false),
        ("yes", false),
        ("", false),
    ] {
        // SAFETY: #[serial]; the var is removed before the next test runs.
        unsafe { std::env::set_var("RESTREAMER_FB_ENABLED", value) };
        let mut config = Config::for_testing();
        config.facebook.enabled = !expected;
        config.apply_env_overrides();
        assert_eq!(
            config.facebook.enabled, expected,
            "RESTREAMER_FB_ENABLED={value:?} must set facebook.enabled={expected}"
        );
    }
    // SAFETY: cleaning up the env var set by this test.
    unsafe { std::env::remove_var("RESTREAMER_FB_ENABLED") };
}

/// A config.json written before #166/#84 has neither field: the defaults
/// must be the Graph API version the client was built against and a 2.5 h
/// long-stream warning, never an empty version or a 0/1 s threshold.
#[test]
fn fb_api_version_and_long_stream_warn_defaults() {
    assert_eq!(FacebookConfig::default().api_version, "v21.0");
    assert_eq!(DeliveryConfig::default().long_stream_warn_secs, 9000);

    let json = r#"{
        "client_uuid": "abc",
        "facebook": { "enabled": true, "page_id": "p", "page_access_token": "t" },
        "delivery": {},
        "s3": {
            "bucket": "b", "region": "r", "endpoint": "e",
            "access_key_id": "k", "secret_access_key": "s"
        }
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    assert_eq!(config.facebook.api_version, "v21.0");
    assert_eq!(config.delivery.long_stream_warn_secs, 9000);
}

#[test]
fn validate_rejects_empty_client_uuid() {
    let config = Config::default();
    assert!(config.validate().is_err());
    assert!(config.validate().unwrap_err().contains("client_uuid"));
}

#[test]
fn validate_rejects_empty_s3_credentials() {
    let mut config = Config::for_testing();
    config.s3.access_key_id = String::new();
    assert!(config.validate().is_err());
    assert!(config.validate().unwrap_err().contains("access_key_id"));
}

#[test]
fn validate_accepts_valid_config() {
    let config = Config::for_testing();
    assert!(config.validate().is_ok());
}

#[test]
fn s3_region_guard_fires_on_nonstandard_region() {
    // #278: a stale per-install config.json can carry a degraded/wrong
    // region (the 2026-06-24 incident: streampp silently ran on nbg1).
    // The guard must report non-standard for exactly that case, and it
    // must NOT be a validate() error -- a non-standard region is a loud
    // signal, never a hard rejection (rescoped away from auto-override).
    let mut config = Config::for_testing();
    config.s3.region = "nbg1".to_string();
    assert!(
        !config.s3_region_is_standard(),
        "nbg1 must be flagged as non-standard"
    );
    assert!(
        config.validate().is_ok(),
        "a non-standard region must not fail validate() -- guard-only, not enforcement"
    );
}

#[test]
fn s3_region_guard_passes_on_standard_region() {
    let mut config = Config::for_testing();
    config.s3.region = STANDARD_S3_REGION.to_string();
    assert!(config.s3_region_is_standard());
}

#[test]
fn s3_region_guard_default_config_is_standard() {
    // Config::default() already hardcodes fsn1 (precedent:
    // HetznerConfig::location's default) -- the guard must agree.
    let config = Config::default();
    assert!(config.s3_region_is_standard());
    assert_eq!(config.s3.region, STANDARD_S3_REGION);
}

#[test]
fn validate_rejects_non_positive_skew_threshold() {
    // #354: a non-positive threshold would latch the ingest-skew banner
    // (and block Start Delivering) on a perfectly healthy stream.
    let mut config = Config::for_testing();
    config.inpoint.skew_threshold_ms = 0;
    let err = config.validate().unwrap_err();
    assert!(
        err.contains("skew_threshold_ms"),
        "Error should mention skew_threshold_ms: {err}"
    );

    config.inpoint.skew_threshold_ms = -1;
    assert!(config.validate().is_err());
}

#[test]
fn validate_rejects_ts_chunk_format() {
    let mut config = Config::for_testing();
    config.inpoint.chunk_format = "ts".to_string();
    let err = config.validate().unwrap_err();
    assert!(err.contains("ts"), "Error should mention ts: {err}");
}

#[test]
fn tls_config_defaults() {
    let json = r#"{
        "client_uuid": "test",
        "s3": { "bucket": "b", "region": "r", "endpoint": "e", "access_key_id": "a", "secret_access_key": "s" },
        "delivery": { "snapshot_label": "test" },
        "api": {}
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    assert!(!config.api.tls);
    assert_eq!(config.api.https_port, 443);
    assert_eq!(config.api.tls_cert, "cert.pem");
    assert_eq!(config.api.tls_key, "key.pem");
    assert!(config.api.https_domain.is_none());
}

#[test]
fn tls_config_explicit() {
    let json = r#"{
        "client_uuid": "test",
        "s3": { "bucket": "b", "region": "r", "endpoint": "e", "access_key_id": "a", "secret_access_key": "s" },
        "delivery": { "snapshot_label": "test" },
        "api": {
            "tls": true,
            "https_port": 8443,
            "tls_cert": "my-cert.pem",
            "tls_key": "my-key.pem",
            "https_domain": "streamsnv.newlevel.media"
        }
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    assert!(config.api.tls);
    assert_eq!(config.api.https_port, 8443);
    assert_eq!(config.api.tls_cert, "my-cert.pem");
    assert_eq!(config.api.tls_key, "my-key.pem");
    assert_eq!(
        config.api.https_domain.as_deref(),
        Some("streamsnv.newlevel.media")
    );
}

#[test]
fn event_s3_prefix_composes_client_uuid_and_event_name() {
    let config = Config {
        client_uuid: "abc-uuid".to_string(),
        ..Config::default()
    };
    assert_eq!(
        config.event_s3_prefix("sunday-service"),
        "abc-uuid/sunday-service"
    );
}

#[test]
fn client_s3_base_is_client_uuid_slash() {
    let config = Config {
        client_uuid: "abc-uuid".to_string(),
        ..Config::default()
    };
    assert_eq!(config.client_s3_base(), "abc-uuid/");
}

#[test]
fn notifications_default_is_empty_disabled() {
    // Absent `notifications` block -> empty webhook -> disabled (#261).
    let json = r#"{
        "client_uuid": "abc",
        "s3": { "bucket": "b", "region": "r", "endpoint": "e", "access_key_id": "k", "secret_access_key": "s" }
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    assert!(config.notifications.discord_webhook_url.is_empty());
}

#[test]
fn notifications_webhook_roundtrips() {
    let json = r#"{
        "client_uuid": "abc",
        "s3": { "bucket": "b", "region": "r", "endpoint": "e", "access_key_id": "k", "secret_access_key": "s" },
        "notifications": { "discord_webhook_url": "https://discord.example/webhook/xyz" }
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    assert_eq!(
        config.notifications.discord_webhook_url,
        "https://discord.example/webhook/xyz"
    );
    // Survives a save/load roundtrip.
    let reparsed: Config = serde_json::from_str(&serde_json::to_string(&config).unwrap()).unwrap();
    assert_eq!(
        reparsed.notifications.discord_webhook_url,
        "https://discord.example/webhook/xyz"
    );
}

#[test]
fn notifications_bot_fields_roundtrip_and_default_empty() {
    // Absent bot fields default to empty (bot mode disabled) — #306.
    let json_min = r#"{
        "client_uuid": "abc",
        "s3": { "bucket": "b", "region": "r", "endpoint": "e", "access_key_id": "k", "secret_access_key": "s" }
    }"#;
    let cfg_min: Config = serde_json::from_str(json_min).unwrap();
    assert!(cfg_min.notifications.discord_bot_token.is_empty());
    assert!(cfg_min.notifications.discord_channel_id.is_empty());

    // Bot fields parse and survive a save/load roundtrip — #306.
    let json = r#"{
        "client_uuid": "abc",
        "s3": { "bucket": "b", "region": "r", "endpoint": "e", "access_key_id": "k", "secret_access_key": "s" },
        "notifications": { "discord_bot_token": "Bot.tok.value", "discord_channel_id": "1373592666733940816" }
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    assert_eq!(config.notifications.discord_bot_token, "Bot.tok.value");
    assert_eq!(
        config.notifications.discord_channel_id,
        "1373592666733940816"
    );
    let reparsed: Config = serde_json::from_str(&serde_json::to_string(&config).unwrap()).unwrap();
    assert_eq!(reparsed.notifications.discord_bot_token, "Bot.tok.value");
    assert_eq!(
        reparsed.notifications.discord_channel_id,
        "1373592666733940816"
    );
}

#[test]
fn s3_config_debug_redacts_credentials() {
    let config = Config::for_testing();
    let debug_str = format!("{:?}", config.s3);
    assert!(debug_str.contains("***"));
    assert!(!debug_str.contains("test-key"));
    assert!(!debug_str.contains("test-secret"));
}

/// #368: an installed config.json predates the stall-detector section. It
/// must load with the designed tiers, and a partial section keeps the
/// defaults for the fields it omits.
#[test]
fn stall_detector_settings_default_to_the_designed_tiers() {
    let base = r#""client_uuid": "abc",
        "s3": { "bucket": "b", "region": "r", "endpoint": "e", "access_key_id": "k", "secret_access_key": "s" }"#;
    let config: Config = serde_json::from_str(&format!("{{{base}}}")).unwrap();
    assert_eq!(
        config.stall_detector,
        StallDetectorSettings {
            probe_interval_ms: 100,
            record_threshold_ms: 500,
            audit_threshold_ms: 700,
            severe_threshold_ms: 5_000,
            tick_late_threshold_ms: 250,
            audit_min_interval_ms: 10_000,
        }
    );
    assert_eq!(config.stall_detector, StallDetectorSettings::default());

    let partial: Config = serde_json::from_str(&format!(
        r#"{{{base}, "stall_detector": {{ "audit_threshold_ms": 900 }} }}"#
    ))
    .unwrap();
    assert_eq!(
        partial.stall_detector,
        StallDetectorSettings {
            audit_threshold_ms: 900,
            ..StallDetectorSettings::default()
        }
    );
}

#[test]
fn av_gate_defaults_point_into_the_av_gate_dir_beside_the_config() {
    // #357: an absent `av_gate` block yields the designed defaults, and a
    // partial block keeps the rest.
    let base = r#""client_uuid": "abc",
        "s3": { "bucket": "b", "region": "r", "endpoint": "e", "access_key_id": "k", "secret_access_key": "s" }"#;
    let config: Config = serde_json::from_str(&format!("{{{base}}}")).unwrap();
    let dir = Config::default_path().parent().unwrap().join("av-gate");
    assert_eq!(
        config.av_gate,
        AvGateConfig {
            oauth_file: dir.join("oauth.json").to_string_lossy().into_owned(),
            api_token_file: dir.join("api-token").to_string_lossy().into_owned(),
            event_name: "E2E-Test".to_string(),
            stream_title: "e2e rtmp".to_string(),
            idle_timeout_secs: 2_700,
            processing_timeout_secs: 7_200,
            daily_quota_budget: 4_000,
        }
    );
    assert_eq!(config.av_gate, AvGateConfig::default());
    assert_eq!(Config::default().av_gate, AvGateConfig::default());
    assert_eq!(Config::for_testing().av_gate, AvGateConfig::default());

    let partial: Config = serde_json::from_str(&format!(
        r#"{{{base}, "av_gate": {{ "idle_timeout_secs": 60 }} }}"#
    ))
    .unwrap();
    assert_eq!(
        partial.av_gate,
        AvGateConfig {
            idle_timeout_secs: 60,
            ..AvGateConfig::default()
        }
    );
}

/// #470: a config.json that still has the removed backup-ingest switch (both
/// boxes) loads, and the other delivery values in it hold.
#[test]
fn a_config_with_the_removed_backup_ingest_switch_still_loads() {
    let mut json = serde_json::to_value(Config::for_testing()).unwrap();
    json["delivery"]["youtube_backup_ingest"] = serde_json::json!(false);
    json["delivery"]["delivery_delay_secs"] = serde_json::json!(77);
    let config: Config = serde_json::from_value(json).unwrap();
    assert_eq!(config.delivery.delivery_delay_secs, 77);
}

/// #441: the Hetzner capacity fallback order is nbg1, fsn1, hel1, both for a
/// config.json written before the field existed and for `Default`.
#[test]
fn hetzner_fallback_locations_default_to_nbg1_fsn1_hel1() {
    let expected = vec!["nbg1".to_string(), "fsn1".to_string(), "hel1".to_string()];
    let old: HetznerConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(
        old.fallback_locations, expected,
        "a config without the field"
    );
    assert_eq!(HetznerConfig::default().fallback_locations, expected);
}

/// #448: the ACME defaults, from serde (an `acme` block with no fields) and
/// from `Default`. A config of 0.29 has four fields more (#480) and loads.
#[test]
fn acme_config_defaults_are_the_designed_values() {
    let old = r#"{"cert_dir": "acme", "directory": "https://ca.test/directory",
                  "email": null, "propagation_s": 20}"#;
    for (label, acme) in [
        ("serde", serde_json::from_str("{}").unwrap()),
        ("0.29", serde_json::from_str(old).unwrap()),
        ("Default", AcmeConfig::default()),
    ] {
        assert!(!acme.enabled, "{label}");
        assert_eq!(acme.hostname, None, "{label}");
        assert_eq!(acme.token_file, "acme-cloudflare-token", "{label}");
    }
}

/// #446: the source-end auto-stop waits 30 min by default (serde and
/// `Default`), and an explicit value is kept.
#[test]
fn source_end_auto_stop_defaults_to_1800_secs() {
    let old: DeliveryConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(
        old.source_end_auto_stop_secs, 1800,
        "a config without the field"
    );
    assert_eq!(DeliveryConfig::default().source_end_auto_stop_secs, 1800);
    let off: DeliveryConfig = serde_json::from_str(r#"{"source_end_auto_stop_secs": 0}"#).unwrap();
    assert_eq!(off.source_end_auto_stop_secs, 0);
}

/// #488: an address of streamer that cannot be used is refused by the whole
/// config's check, so it is never saved.
#[test]
fn validate_refuses_a_wrong_address_of_streamer() {
    let mut config = Config::for_testing();
    assert_eq!(config.validate(), Ok(()));
    config.broadcast.app = crate::broadcast::BroadcastApp::Streamer;
    config.broadcast.streamer_url = "127.0.0.1:8785".into();
    let err = config.validate().unwrap_err();
    assert!(err.contains("broadcast.streamer_url"), "{err}");
}
