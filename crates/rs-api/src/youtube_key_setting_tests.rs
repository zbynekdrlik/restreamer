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

mod with_youtube {
    use super::*;
    use rs_core::db::youtube_oauth as yo;
    use rs_core::db::{create_memory_pool, run_migrations};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const STREAMS: &str = r#"{"items":[
        {"id":"s1","snippet":{"title":"4K"},"status":{"streamStatus":"ready"},"cdn":{"resolution":"2160p","frameRate":"30fps","ingestionInfo":{"streamName":"key-fixed"}}},
        {"id":"s2","snippet":{"title":"v"},"status":{"streamStatus":"ready"},"cdn":{"resolution":"variable","frameRate":"variable","ingestionInfo":{"streamName":"key-variable"}}}]}"#;

    const ON: VpsEndpointSwitches = VpsEndpointSwitches {
        youtube_backup_ingest: true,
        fault_injection: true,
    };

    /// Endpoints with these (alias, type, key), one connected channel, and a
    /// YouTube that must be asked exactly `asked` times.
    async fn setup(
        endpoints: &[(&str, &str, &str)],
        status: u16,
        asked: u64,
    ) -> (sqlx::SqlitePool, Vec<EndpointConfig>, MockServer) {
        *cache_lock() = None;
        let pool = create_memory_pool().await.unwrap();
        run_migrations(&pool).await.unwrap();
        yo::upsert_oauth_by_label(
            &pool,
            "church",
            "TOK",
            "refresh",
            "https://oauth2.googleapis.com/token",
            "cid",
            "csec",
            "https://www.googleapis.com/auth/youtube.readonly",
            Some("2099-01-01T00:00:00Z"),
        )
        .await
        .unwrap();
        for (alias, service, key) in endpoints {
            rs_core::db::v2::create_endpoint_config(&pool, alias, service, key, false)
                .await
                .unwrap();
        }
        let configs = rs_core::db::v2::list_endpoint_configs(&pool).await.unwrap();
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/liveStreams"))
            .respond_with(ResponseTemplate::new(status).set_body_string(STREAMS))
            .expect(asked)
            .mount(&server)
            .await;
        unsafe { std::env::set_var("YOUTUBE_API_BASE", server.uri()) };
        (pool, configs, server)
    }

    fn teardown() {
        unsafe { std::env::remove_var("YOUTUBE_API_BASE") };
        *cache_lock() = None;
    }

    fn backup_of(configs: &[EndpointConfig], got: &[VpsEndpointSwitches], alias: &str) -> bool {
        assert_eq!(configs.len(), got.len());
        let i = configs.iter().position(|c| c.alias == alias).unwrap();
        assert!(got[i].fault_injection, "the other switch is kept");
        got[i].youtube_backup_ingest
    }

    /// Asked once for two starts: the answer is kept.
    #[tokio::test]
    async fn the_backup_stays_off_only_for_the_fixed_key() {
        let _env = crate::yt_health_test_env::env_guard().lock().await;
        let eps = [
            ("fixed", "YT_RTMP", "key-fixed"),
            ("variable", "YT_RTMP", "key-variable"),
            ("foreign", "YT_RTMP", "key-elsewhere"),
            ("face", "FB", "key-fixed"),
        ];
        let (pool, configs, server) = setup(&eps, 200, 1).await;
        switches_per_endpoint(&pool, &configs, ON).await;
        let got = switches_per_endpoint(&pool, &configs, ON).await;
        teardown();
        assert!(!backup_of(&configs, &got, "fixed"));
        assert!(backup_of(&configs, &got, "variable"));
        assert!(backup_of(&configs, &got, "foreign"));
        assert!(backup_of(&configs, &got, "face"), "not a YouTube endpoint");
        server.verify().await;
    }

    /// With the backup off, or without a YouTube endpoint, YouTube is not asked.
    #[tokio::test]
    async fn youtube_is_not_asked_when_no_backup_can_start() {
        let _env = crate::yt_health_test_env::env_guard().lock().await;
        let (pool, configs, server) = setup(&[("fixed", "YT_RTMP", "key-fixed")], 200, 0).await;
        let off = VpsEndpointSwitches {
            youtube_backup_ingest: false,
            ..ON
        };
        assert_eq!(switches_per_endpoint(&pool, &configs, off).await, [off]);
        let mut facebook = configs.clone();
        facebook[0].service_type = "FB".into();
        assert_eq!(switches_per_endpoint(&pool, &facebook, ON).await, [ON]);
        teardown();
        server.verify().await;
    }

    /// A refused probe leaves the backup on and is asked again next time.
    #[tokio::test]
    async fn a_failed_probe_is_unknown_and_not_kept() {
        let _env = crate::yt_health_test_env::env_guard().lock().await;
        let (pool, configs, server) = setup(&[("fixed", "YT_RTMP", "key-fixed")], 403, 2).await;
        assert_eq!(switches_per_endpoint(&pool, &configs, ON).await, [ON]);
        assert_eq!(switches_per_endpoint(&pool, &configs, ON).await, [ON]);
        teardown();
        server.verify().await;
    }

    #[tokio::test]
    async fn the_route_lists_enabled_youtube_endpoints_without_their_keys() {
        let _env = crate::yt_health_test_env::env_guard().lock().await;
        let eps = [
            ("fixed", "YT_RTMP", "key-fixed"),
            ("variable", "YT_RTMP", "key-variable"),
            ("foreign", "YT_RTMP", "key-elsewhere"),
            ("face", "FB", "key-fixed"),
            ("unused", "YT_RTMP", "key-fixed"),
        ];
        let (pool, _configs, _server) = setup(&eps, 200, 1).await;
        sqlx::query("update endpoint_configs set enabled = 0 where alias = 'unused'")
            .execute(&pool)
            .await
            .unwrap();
        let (ws_tx, _) = tokio::sync::broadcast::channel(16);
        let state = AppState::new_for_tests(pool, rs_core::config::Config::for_testing(), ws_tx);
        let Json(listed) = list(State(state)).await.unwrap();
        teardown();
        let body = serde_json::to_vec(&listed).unwrap();
        assert!(!String::from_utf8_lossy(&body).contains("key-"));
        let mut rows: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
        rows.sort_by_key(|r| r["endpoint_id"].as_i64());
        let short: Vec<_> = rows
            .iter()
            .map(|r| {
                (
                    r["alias"].as_str().unwrap(),
                    r["verdict"].as_str().unwrap(),
                    r["setting"].as_str(),
                )
            })
            .collect();
        assert_eq!(
            short,
            [
                ("fixed", "fixed", Some("2160p 30fps")),
                ("variable", "variable", None),
                ("foreign", "unknown", None),
            ]
        );
    }
}
