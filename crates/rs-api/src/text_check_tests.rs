//! #83: which texts get checked, how often, and what the operator sees.

use super::*;
use crate::yt_health_test_env::env_guard;
use rs_core::config::Config;
use rs_core::db::av_gate::AvGateSessionRow;
use rs_core::rig::RigState;
use rs_core::text_check::Field;
use serde_json::{Value, json};
use wiremock::matchers::{body_string_contains, header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const NOW: &str = "2027-01-03T08:00:00Z";

fn now() -> DateTime<Utc> {
    NOW.parse().unwrap()
}

/// A box with the OpenRouter key `key` and one sign-in per label.
async fn a_box(key: &str, labels: &[&str], rig: RigState) -> AppState {
    let pool = db::create_memory_pool().await.unwrap();
    db::run_migrations(&pool).await.unwrap();
    for label in labels {
        db::youtube_oauth::upsert_oauth_by_label(
            &pool,
            label,
            &format!("token-{label}"),
            "refresh",
            "https://oauth2.googleapis.com/token",
            "cid",
            "csec",
            "https://www.googleapis.com/auth/youtube.readonly",
            Some("2099-01-01T00:00:00Z"),
        )
        .await
        .unwrap();
    }
    let mut config = Config::for_testing();
    config.text_check.api_key = key.into();
    let (ws_tx, _) = broadcast::channel(16);
    let (audit_tx, _) = tokio::sync::mpsc::channel(16);
    AppState::new_with_rig_state(pool, config, ws_tx, audit_tx, rig)
}

fn announced(id: &str, title: &str, starts: &str) -> Value {
    json!({ "id": id, "snippet": {
        "title": title, "description": "Vitajte", "scheduledStartTime": starts,
    }})
}

/// YouTube shows the sign-in `label` these live and announced broadcasts of
/// the channel `Kanál <label>`.
async fn channel(server: &MockServer, label: &str, live: Value, upcoming: Value) {
    let token = format!("Bearer token-{label}");
    for (status, items) in [("active", live), ("upcoming", upcoming)] {
        Mock::given(method("GET"))
            .and(path("/liveBroadcasts"))
            .and(query_param("broadcastStatus", status))
            .and(header("authorization", token.as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "items": items })))
            .mount(server)
            .await;
    }
    let name = json!({ "items": [{ "snippet": { "title": format!("Kanál {label}") } }] });
    Mock::given(method("GET"))
        .and(path("/channels"))
        .and(header("authorization", token.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_json(name))
        .mount(server)
        .await;
}

/// The model finds `pozíva` in every text that has it, nothing in others.
async fn model(server: &MockServer) {
    let reply = |mistakes: Value| {
        let content = json!({ "mistakes": mistakes }).to_string();
        ResponseTemplate::new(200)
            .set_body_json(json!({ "choices": [{ "message": { "content": content } }] }))
    };
    let found = json!([{ "field": "title", "wrong": "pozíva", "right": "pozýva" }]);
    Mock::given(method("POST"))
        .and(body_string_contains("pozíva"))
        .respond_with(reply(found))
        .with_priority(1)
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .respond_with(reply(json!([])))
        .with_priority(2)
        .mount(server)
        .await;
}

/// How often `endpoint` was called.
async fn calls(server: &MockServer, endpoint: &str) -> usize {
    let all = server.received_requests().await.unwrap();
    all.iter().filter(|r| r.url.path() == endpoint).count()
}

/// How many texts the model was asked about.
async fn asked(server: &MockServer) -> usize {
    calls(server, "/chat/completions").await
}

/// Run a round against `server` as YouTube and as OpenRouter.
async fn a_round(state: &AppState, server: &MockServer) {
    a_round_with(state, server, &QuotaTracker::new(10_000)).await;
}

async fn a_round_with(state: &AppState, server: &MockServer, quota: &QuotaTracker) {
    unsafe { std::env::set_var("YOUTUBE_API_BASE", server.uri()) };
    let done = round(state, &Checker::new(server.uri()), quota, now()).await;
    unsafe { std::env::remove_var("YOUTUBE_API_BASE") };
    done.unwrap();
}

async fn view(state: &AppState) -> Value {
    let Json(view) = get_text_check(State(state.clone())).await.unwrap();
    serde_json::to_value(view).unwrap()
}

#[tokio::test]
async fn a_mistake_is_shown_with_its_channel_and_a_text_is_checked_once() {
    let _env = env_guard().lock().await;
    let server = MockServer::start().await;
    let state = a_box("K", &["church", "twin"], RigState::On).await;
    let ours = json!([
        announced("b1", "Boh nás pozíva", "2027-01-03T09:00:00Z"),
        announced("b2", "Nedeľa", "2027-01-10T09:00:00Z"),
    ]);
    // Two sign-ins of one channel see the same broadcasts.
    channel(&server, "church", json!([]), ours.clone()).await;
    channel(&server, "twin", json!([]), ours).await;
    model(&server).await;

    a_round(&state, &server).await;
    let mistake = json!({ "field": "title", "wrong": "pozíva", "right": "pozýva" });
    let shown = json!({
        "enabled": true,
        "checked_at": NOW,
        "problem": null,
        "unread": [],
        "checked": 2,
        "broadcasts": [{
            "id": "b1",
            "channel": "Kanál church",
            "title": "Boh nás pozíva",
            "live": false,
            "mistakes": [mistake],
        }],
    });
    assert_eq!(view(&state).await, shown);
    assert_eq!(asked(&server).await, 2);

    a_round(&state, &server).await;
    assert_eq!(view(&state).await, shown);
    assert_eq!(asked(&server).await, 2, "an unchanged text costs nothing");
    assert_eq!(
        calls(&server, "/channels").await,
        2,
        "nor does a known name"
    );
}

#[tokio::test]
async fn without_a_budget_youtube_is_not_asked() {
    let _env = env_guard().lock().await;
    let server = MockServer::start().await;
    let state = a_box("K", &["a", "b", "c"], RigState::On).await;
    let live = |title| json!([{ "id": title, "snippet": { "title": title } }]);
    for label in ["a", "b", "c"] {
        channel(&server, label, live(label), json!([])).await;
    }
    model(&server).await;

    // `a` with its name, the texts of `b`, nothing of `c`: the last 3 000 of
    // the day are left to the check of a running broadcast.
    let quota = QuotaTracker::new(3_000 + 2 * texts::TEXTS_UNITS + texts::TITLE_UNITS);
    a_round_with(&state, &server, &quota).await;
    assert_eq!(view(&state).await["unread"], json!(["c"]));
    assert_eq!(calls(&server, "/liveBroadcasts").await, 4);
    assert_eq!(calls(&server, "/channels").await, 1);

    // A channel that says nothing needs no name.
    let state = a_box("K", &["a"], RigState::On).await;
    let silent = MockServer::start().await;
    channel(&silent, "a", json!([]), json!([])).await;
    a_round(&state, &silent).await;
    assert_eq!(calls(&silent, "/channels").await, 0);
}

#[tokio::test]
async fn the_loop_checks_at_the_start_and_ends_with_the_service() {
    let state = a_box("K", &[], RigState::On).await;
    let (shutdown, ending) = broadcast::channel(1);
    let task = tokio::spawn(run_text_check(state.clone(), ending));
    let checked = async {
        while state.text_check.seen().checked_at.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let limit = Duration::from_secs(10);
    tokio::time::timeout(limit, checked).await.unwrap();
    shutdown.send(()).unwrap();
    tokio::time::timeout(limit, task).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_word_put_aside_disappears_and_its_text_stays_checked() {
    let _env = env_guard().lock().await;
    let server = MockServer::start().await;
    let state = a_box("K", &["church"], RigState::On).await;
    let live = json!([{ "id": "b1", "snippet": { "title": "Boh nás pozíva" } }]);
    channel(&server, "church", live, json!([])).await;
    model(&server).await;
    a_round(&state, &server).await;
    assert_eq!(view(&state).await["broadcasts"][0]["live"], true);

    let say = |wrong: &str| {
        let wrong = wrong.to_string();
        ignore(State(state.clone()), Json(Ignored { wrong }))
    };
    assert_eq!(say(" ").await, StatusCode::BAD_REQUEST);
    assert_eq!(say(&"x".repeat(201)).await, StatusCode::BAD_REQUEST);
    assert_eq!(say(&"x".repeat(200)).await, StatusCode::NO_CONTENT);
    assert_eq!(view(&state).await["broadcasts"][0]["id"], "b1");
    assert_eq!(say("pozíva").await, StatusCode::NO_CONTENT);
    let after = view(&state).await;
    assert_eq!(after["broadcasts"], json!([]));
    assert_eq!(after["checked"], 1);
}

#[tokio::test]
async fn only_texts_viewers_see_or_will_see_are_checked() {
    let _env = env_guard().lock().await;
    let server = MockServer::start().await;
    let state = a_box("K", &["church"], RigState::On).await;
    let mut session = AvGateSessionRow::new_starting("s", "ci", "t", NOW);
    session.broadcast_id = Some("ours".into());
    db::av_gate::save(&state.pool, &session).await.unwrap();
    let upcoming = json!([
        announced("late", "Mešká", "2027-01-02T08:00:01Z"),
        announced("abandoned", "Nikdy", "2027-01-02T08:00:00Z"),
        announced("ours", "Meranie", "2027-01-03T09:00:00Z"),
        { "id": "draft", "snippet": { "title": "Bez času" } },
    ]);
    channel(&server, "church", json!([]), upcoming).await;
    model(&server).await;

    a_round(&state, &server).await;
    let seen = state.text_check.seen();
    let ids: Vec<&str> = seen.texts().map(|(_, t)| t.id.as_str()).collect();
    assert_eq!(ids, ["late"]);
    assert_eq!(asked(&server).await, 1);
}

#[tokio::test]
async fn a_channel_that_cannot_be_read_is_named_and_keeps_its_mistakes() {
    let _env = env_guard().lock().await;
    let state = a_box("K", &["church", "gone"], RigState::On).await;
    let server = MockServer::start().await;
    let live = json!([{ "id": "b1", "snippet": { "title": "Boh nás pozíva" } }]);
    channel(&server, "church", live, json!([])).await;
    model(&server).await;
    a_round(&state, &server).await;
    let first = view(&state).await;
    // Never read, so only the name of the sign-in is known.
    assert_eq!(first["unread"], json!(["gone"]));

    let down = MockServer::start().await;
    a_round(&state, &down).await;
    let after = view(&state).await;
    assert_eq!(after["unread"], json!(["Kanál church", "gone"]));
    assert_eq!(after["broadcasts"], first["broadcasts"]);
}

#[tokio::test]
async fn a_check_that_does_not_work_says_why_and_is_tried_again() {
    let _env = env_guard().lock().await;
    let state = a_box("K", &["church"], RigState::On).await;
    let texts = json!([
        { "id": "b1", "snippet": { "title": "Prvý" } },
        { "id": "b2", "snippet": { "title": "Druhý" } },
    ]);
    for (status, problem, questions) in [(402, "credit", 1), (503, "service", 2)] {
        let server = MockServer::start().await;
        channel(&server, "church", texts.clone(), json!([])).await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status))
            .mount(&server)
            .await;
        a_round(&state, &server).await;
        let shown = view(&state).await;
        assert_eq!(shown["problem"], problem);
        assert_eq!(shown["checked"], 0);
        // Without credit the second text would meet the same.
        assert_eq!(asked(&server).await, questions);
    }

    let server = MockServer::start().await;
    channel(&server, "church", texts, json!([])).await;
    model(&server).await;
    a_round(&state, &server).await;
    let shown = view(&state).await;
    assert_eq!(shown["problem"], Value::Null);
    assert_eq!(shown["checked"], 2);
}

#[tokio::test]
async fn without_a_key_or_with_the_rig_off_nothing_is_read() {
    let _env = env_guard().lock().await;
    let server = MockServer::start().await;
    for (key, rig, enabled) in [(" ", RigState::On, false), ("K", RigState::Off, true)] {
        let state = a_box(key, &["church"], rig).await;
        a_round(&state, &server).await;
        let shown = view(&state).await;
        assert_eq!(shown["enabled"], enabled);
        assert_eq!(shown["checked_at"], Value::Null);
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn an_old_result_is_deleted() {
    let _env = env_guard().lock().await;
    let server = MockServer::start().await;
    let state = a_box("K", &[], RigState::On).await;
    let old = now() - KEEP_RESULTS - TimeDelta::seconds(1);
    let mistake = Mistake {
        field: Field::Title,
        wrong: "a".into(),
        right: "b".into(),
    };
    for (hash, at) in [("old", old), ("kept", now() - KEEP_RESULTS)] {
        db::text_check::put_text_check(&state.pool, hash, std::slice::from_ref(&mistake), at)
            .await
            .unwrap();
    }
    a_round(&state, &server).await;
    let stored = async |hash| {
        let row = db::text_check::get_text_check(&state.pool, hash).await;
        row.unwrap().is_some()
    };
    assert!(!stored("old").await);
    assert!(stored("kept").await);
}

#[test]
fn a_changed_title_or_description_is_another_text() {
    let text = |title: &str, description: &str| BroadcastText {
        id: "b".into(),
        title: title.into(),
        description: description.into(),
        starts_at: None,
        live: true,
    };
    let base = hash(&text("ab", "c"));
    assert_eq!(
        base,
        hash(&BroadcastText {
            id: "x".into(),
            live: false,
            ..text("ab", "c")
        })
    );
    assert_ne!(base, hash(&text("a", "bc")));
    assert_ne!(base, hash(&text("ab", "d")));
}
