use super::*;
use crate::control_room::{Account, ControlRooms};
use rs_core::config::Config;

const VIDEO: &str = "DXfirv_vT-E";

struct Box_ {
    state: AppState,
    audit: mpsc::Receiver<AuditRow>,
    _dir: tempfile::TempDir,
}

/// A box with one event and these endpoints (alias, type, fast).
async fn a_box(endpoints: &[(&str, &str, bool)]) -> (Box_, i64, Vec<i64>) {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let event = db::upsert_streaming_event(&pool, "Service").await.unwrap();
    let mut ids = Vec::new();
    for (alias, kind, fast) in endpoints {
        let id = db::v2::create_endpoint_config(&pool, alias, kind, "k", *fast)
            .await
            .unwrap();
        db::v2::attach_endpoint_to_event(&pool, event, id)
            .await
            .unwrap();
        ids.push(id);
    }
    let (ws_tx, _) = broadcast::channel(16);
    let (audit_tx, audit) = mpsc::channel(16);
    let state = AppState::new(pool, Config::for_testing(), ws_tx, audit_tx)
        .with_control_rooms(Arc::new(ControlRooms::new(dir.path())));
    let b = Box_ {
        state,
        audit,
        _dir: dir,
    };
    (b, event, ids)
}

async fn tell(state: &AppState, id: i64, video: Option<&str>) -> Result<StatusCode, StatusCode> {
    let video = video.map(String::from);
    set(State(state.clone()), Path(id), Json(Broadcast { video }))
        .await
        .map_err(|e| e.0)
}

#[tokio::test]
async fn the_normal_youtube_outputs_of_the_delivered_event_are_wanted() {
    let (b, event, ids) = a_box(&[
        ("YT", "YT_RTMP", false),
        ("YT fast", "YT_RTMP", true),
        ("FB", "FB", false),
        ("YT new", "YT_RTMP", false),
    ])
    .await;
    assert_eq!(
        tell(&b.state, ids[0], Some(VIDEO)).await,
        Ok(StatusCode::NO_CONTENT)
    );
    let w = |i: usize, alias: &str, video: Option<&str>| Wanted {
        event_id: event,
        endpoint_id: ids[i],
        alias: alias.into(),
        video: video.map(String::from),
    };
    let both = vec![w(0, "YT", Some(VIDEO)), w(3, "YT new", None)];
    assert_eq!(wanted(&b.state).await.unwrap(), both);
    db::update_streaming_event_flags(&b.state.pool, event, true, false)
        .await
        .unwrap();
    assert_eq!(wanted(&b.state).await.unwrap(), [], "only received");
}

#[tokio::test]
async fn the_broadcast_comes_from_the_room_unless_it_is_told() {
    let (b, _, ids) = a_box(&[("YT", "YT_RTMP", false)]).await;
    let of = |room: Option<&str>| b.state.output_watch.video(ids[0], room);
    let room = format!("https://studio.youtube.com/video/{VIDEO}/livestreaming?c=UC1");
    assert_eq!(of(Some(&room)).as_deref(), Some(VIDEO));
    assert_eq!(
        of(Some("https://studio.youtube.com/channel/UC1/livestreaming")),
        None
    );
    assert_eq!(of(None), None);
    tell(&b.state, ids[0], Some("00Ct_dhOToM")).await.unwrap();
    assert_eq!(of(Some(&room)).as_deref(), Some("00Ct_dhOToM"));
    tell(&b.state, ids[0], None).await.unwrap();
    assert_eq!(of(Some(&room)).as_deref(), Some(VIDEO));
    for bad in [
        "",
        "short",
        "--exec=rm%20",
        "DXfirv_vT-E/x",
        "DXfirv_vT-E?a",
    ] {
        let refused = Err(StatusCode::BAD_REQUEST);
        assert_eq!(tell(&b.state, ids[0], Some(bad)).await, refused, "{bad}");
    }
    assert_eq!(of(None), None);
}

/// The page comes from the tab map the relay writes.
#[test]
fn the_rooms_page_is_read_from_the_tab_map() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("https://studio.youtube.com/video/{VIDEO}/livestreaming");
    let map = serde_json::json!({ "url": { "7": url } });
    std::fs::write(dir.path().join("control-room-tabs.json"), map.to_string()).unwrap();
    let rooms = ControlRooms::new(dir.path());
    assert_eq!(rooms.saved_url(7), Some(url));
    assert_eq!(rooms.saved_url(8), None);
    rooms.set_account(7, Account::default()).unwrap();
    assert_eq!(
        rooms.saved_url(7),
        None,
        "another account, another broadcast"
    );
}

#[tokio::test]
async fn a_watch_goes_on_until_its_output_changes() {
    let hub = OutputWatch::default();
    let started = Mutex::new(Vec::new());
    let w = |id: i64, video: Option<&str>| Wanted {
        event_id: 1,
        endpoint_id: id,
        alias: format!("YT {id}"),
        video: video.map(String::from),
    };
    let set = |wanted: Vec<Wanted>| {
        hub.set(wanted, |w, video| {
            lock(&started).push(format!("{} {video}", w.alias));
            Running {
                wanted: w.clone(),
                status: Arc::default(),
                task: Some(tokio::spawn(std::future::pending())),
            }
        });
    };
    set(vec![w(1, Some("a")), w(2, None)]);
    set(vec![w(1, Some("a")), w(2, None)]);
    assert_eq!(*lock(&started), ["YT 1 a"]);
    let v = hub.views();
    assert_eq!((v[0].endpoint_id, v[0].alias.as_str()), (1, "YT 1"));
    assert_eq!(v[0].status.unknown, None);
    assert_eq!(v[1].status.unknown.as_deref(), Some(NO_BROADCAST));
    let old = lock(&hub.running)[&1].task.as_ref().unwrap().abort_handle();
    set(vec![w(1, Some("b")), w(2, Some("c"))]);
    assert_eq!(*lock(&started), ["YT 1 a", "YT 1 b", "YT 2 c"]);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !old.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the watch of the old broadcast still runs");

    // The operator looks at the channel's list of videos.
    set(vec![w(1, None), w(2, Some("c"))]);
    assert_eq!(lock(&started).len(), 3);

    // The next event on the same endpoints.
    let told = |id, video: &str| lock(&hub.told).insert(id, video.into());
    told(1, "b");
    told(3, "d");
    let next = Wanted {
        event_id: 2,
        ..w(1, None)
    };
    set(vec![next]);
    assert_eq!(lock(&started).len(), 3);
    assert_eq!(
        hub.views()[0].status.unknown.as_deref(),
        Some(NO_BROADCAST),
        "not the broadcast of the event before"
    );
    assert_eq!(hub.video(1, None), None);
    assert_eq!(hub.video(3, None).as_deref(), Some("d"), "not watched yet");
    set(vec![]);
    assert!(hub.views().is_empty());
}

#[test]
fn a_jump_in_words() {
    let r = |kind, secs, between_secs| {
        describe(&Report {
            at_ms: 0,
            kind,
            secs,
            between_secs,
        })
    };
    assert_eq!(
        r(Kind::Skip, 12.48, 0.1),
        "YouTube left out 12.5 s of our program"
    );
    assert_eq!(
        r(Kind::Skip, 12.48, 0.5),
        "YouTube left out 12.5 s of our program, after 0.5 s of something else"
    );
    assert_eq!(
        r(Kind::Repeat, 1.38, 0.0),
        "YouTube played 1.4 s of our program again"
    );
    assert_eq!(
        r(Kind::Pause, 3.0, 3.0),
        "YouTube played something else for 3.0 s"
    );
}

/// From the ingest to the audit row, against a small YouTube: the program is
/// 30 s of made-up notes, YouTube leaves out 4 s of it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_passage_youtube_left_out_reaches_the_audit_log() {
    use rs_output_watch::aac::adts_frames;
    use wiremock::matchers::path;
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let notes = include_bytes!("../../rs-output-watch/tests/fixtures/notes-30s-44100-mono.aac");
    let frames: Vec<&[u8]> = adts_frames(notes).map(|(_, f)| f).collect();

    let server = MockServer::start().await;
    let mut at = 0;
    let adts: Vec<&[u8]> = frames
        .iter()
        .map(|f| {
            let from = at;
            at += f.len() + 7;
            &notes[from..at]
        })
        .collect();
    // 43 frames are 1 s.
    let output = [&adts[86..559], &adts[731..1250]].concat();
    let segments: Vec<Vec<u8>> = output.chunks(400).map(|c| c.concat()).collect();
    let mut list = "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:0\n".to_string();
    for (i, s) in segments.iter().enumerate() {
        list += &format!("#EXTINF:9.3,\n/seg/{i}\n");
        Mock::given(path(format!("/seg/{i}")))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(s.clone()))
            .mount(&server)
            .await;
    }
    Mock::given(path("/live.m3u8"))
        .respond_with(ResponseTemplate::new(200).set_body_string(list))
        .mount(&server)
        .await;

    let (mut b, event, ids) = a_box(&[("YT", "YT_RTMP", false)]).await;
    tell(&b.state, ids[0], Some(VIDEO)).await.unwrap();
    let file = b._dir.path().join("yt-dlp");
    let answer = format!("print('is_live\\n{}/live.m3u8')", server.uri());
    std::fs::write(&file, answer).unwrap();
    let (stop, stopped) = broadcast::channel(1);
    let timing = Timing {
        poll: Duration::from_millis(20),
        retry: Duration::from_millis(20),
        still: Duration::from_secs(3600),
    };
    let tick = Duration::from_millis(50);
    // The ingest comes first, as it does live.
    let sound = b.state.inpoint_state.sound();
    let run = supervise(b.state.clone(), YtDlp { file }, timing, tick, stopped);
    db::update_streaming_event_flags(&b.state.pool, event, true, false)
        .await
        .unwrap();
    let task = tokio::spawn(run);
    let heard = async |want: u64| {
        while b.state.output_watch.program.read().end() < want {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let play = async {
        // Nobody listens before the watch has started.
        while b.state.output_watch.program.read().end() == 0 {
            sound.offer(&[0xAE, 0, 0x12, 0x08]);
            sound.offer(&[&[0xAE, 1], frames[0]].concat());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        for part in frames.chunks(400) {
            let end = b.state.output_watch.program.read().end();
            for f in part {
                sound.offer(&[&[0xAE, 1], *f].concat());
            }
            heard(end + part.len() as u64 - 1).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), play)
        .await
        .expect("the ingest is not heard");
    db::update_streaming_event_flags(&b.state.pool, event, true, true)
        .await
        .unwrap();

    let row = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let r = b.audit.recv().await.unwrap();
            if r.action == Action::OutputJump {
                return r;
            }
        }
    })
    .await
    .expect("no row");
    assert_eq!(
        (row.severity, row.source),
        (Severity::Warn, Source::Delivery)
    );
    assert_eq!(
        (row.event_id, row.endpoint.as_deref()),
        (Some(event), Some("YT"))
    );
    assert_eq!(
        (&row.detail["kind"], &row.detail["video"]),
        (&"skip".into(), &VIDEO.into())
    );
    let secs = row.detail["secs"].as_f64().unwrap();
    assert!((secs - 4.0).abs() < 0.1, "{secs}");
    assert!(row.detail["at_ms"].as_i64().unwrap() > 1_700_000_000_000);

    let Json(views) = list_of(&b.state).await;
    let v = serde_json::to_value(&views).unwrap();
    assert_eq!(
        (&v[0]["endpoint_id"], &v[0]["alias"]),
        (&ids[0].into(), &"YT".into())
    );
    assert_eq!(v[0]["jumps"][0]["kind"], "skip");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("it does not stop")
        .unwrap();
    assert!(b.state.output_watch.views().is_empty());
}

/// What the service starts: it hears the ingest until the box stops.
#[tokio::test(flavor = "multi_thread")]
async fn the_service_hears_the_ingest() {
    let (b, _, _) = a_box(&[]).await;
    let (stop, stopped) = broadcast::channel(1);
    let task = tokio::spawn(run_output_watch(b.state.clone(), stopped));
    let notes = include_bytes!("../../rs-output-watch/tests/fixtures/notes-30s-44100-mono.aac");
    let (_, frame) = rs_output_watch::aac::adts_frames(notes).next().unwrap();
    let heard = async {
        while b.state.output_watch.program.read().end() == 0 {
            b.state.inpoint_state.sound().offer(&[0xAE, 0, 0x12, 0x08]);
            let tag = [&[0xAE, 1], frame].concat();
            b.state.inpoint_state.sound().offer(&tag);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), heard)
        .await
        .expect("the ingest is not heard");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("it does not stop")
        .unwrap();
}

async fn list_of(state: &AppState) -> Json<Vec<OutputView>> {
    list(State(state.clone())).await
}
