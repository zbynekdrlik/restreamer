use super::*;

fn event(ts_ms: i64, page: &str, control: &str, kind: UsageKind) -> UsageEvent {
    UsageEvent {
        ts_ms,
        page: page.to_string(),
        control: control.to_string(),
        kind,
    }
}

#[test]
fn kinds_have_their_dom_names() {
    assert_eq!(UsageKind::Click.as_str(), "click");
    assert_eq!(UsageKind::Change.as_str(), "change");
    assert_eq!(UsageKind::Submit.as_str(), "submit");
    assert_eq!(UsageKind::Page.as_str(), "page");
}

#[test]
fn a_batch_parses_and_keeps_every_field() {
    let body = br#"{"events":[
        {"ts_ms":1000,"page":"/","control":"nav-settings","kind":"click"},
        {"ts_ms":2000,"page":"/settings","control":"","kind":"page"},
        {"ts_ms":3000,"page":"/settings","control":"s3-region","kind":"change"},
        {"ts_ms":4000,"page":"/settings","control":"<form>","kind":"submit"}]}"#;
    let batch = parse_batch(body, 10_000).unwrap();
    assert_eq!(
        batch.events,
        vec![
            event(1000, "/", "nav-settings", UsageKind::Click),
            event(2000, "/settings", "", UsageKind::Page),
            event(3000, "/settings", "s3-region", UsageKind::Change),
            event(4000, "/settings", "<form>", UsageKind::Submit),
        ]
    );
}

#[test]
fn a_stamp_after_the_arrival_is_capped_at_the_server_clock() {
    let body = br#"{"events":[{"ts_ms":99999,"page":"/","control":"x","kind":"click"},
                               {"ts_ms":500,"page":"/","control":"y","kind":"click"}]}"#;
    let batch = parse_batch(body, 1000).unwrap();
    assert_eq!(batch.events[0].ts_ms, 1000);
    assert_eq!(batch.events[1].ts_ms, 500);
}

#[test]
fn every_malformed_batch_is_refused_with_the_fixed_text() {
    let long = "x".repeat(MAX_TEXT_CHARS + 1);
    let bad: Vec<String> = vec![
        "not json".into(),
        "{}".into(),
        r#"{"events":[{"ts_ms":1,"page":"/","control":"x","kind":"hover"}]}"#.into(),
        r#"{"events":[{"ts_ms":-1,"page":"/","control":"x","kind":"click"}]}"#.into(),
        r#"{"events":[{"ts_ms":1,"page":"/","kind":"click"}]}"#.into(),
        format!(r#"{{"events":[{{"ts_ms":1,"page":"{long}","control":"x","kind":"click"}}]}}"#),
        format!(r#"{{"events":[{{"ts_ms":1,"page":"/","control":"{long}","kind":"click"}}]}}"#),
    ];
    for body in bad {
        assert_eq!(
            parse_batch(body.as_bytes(), 10),
            Err(BATCH_REFUSAL),
            "body {body}"
        );
    }
}

#[test]
fn the_text_limit_counts_characters_not_bytes() {
    let at_limit = "č".repeat(MAX_TEXT_CHARS);
    let body =
        format!(r#"{{"events":[{{"ts_ms":1,"page":"/","control":"{at_limit}","kind":"click"}}]}}"#);
    assert!(parse_batch(body.as_bytes(), 10).is_ok());
}

#[test]
fn the_event_cap_is_exact() {
    let one = event(1, "/", "x", UsageKind::Click);
    let full = UsageBatch {
        events: vec![one.clone(); MAX_EVENTS],
    };
    assert_eq!(check_batch(&full), Ok(()));
    let over = UsageBatch {
        events: vec![one; MAX_EVENTS + 1],
    };
    assert_eq!(check_batch(&over), Err(BATCH_REFUSAL));
}

#[test]
fn a_stamp_of_zero_is_taken_only_a_negative_one_is_refused() {
    let at = |ts_ms| UsageBatch {
        events: vec![event(ts_ms, "/", "x", UsageKind::Click)],
    };
    assert_eq!(check_batch(&at(0)), Ok(()));
    assert_eq!(check_batch(&at(-1)), Err(BATCH_REFUSAL));
}

#[test]
fn an_empty_batch_is_taken() {
    assert_eq!(parse_batch(br#"{"events":[]}"#, 1).unwrap().events, vec![]);
}

#[test]
fn days_default_to_the_whole_retention_and_refuse_out_of_range() {
    assert_eq!(parse_days(None), Ok(RETENTION_DAYS));
    assert_eq!(parse_days(Some("1")), Ok(1));
    assert_eq!(parse_days(Some("400")), Ok(400));
    for raw in ["0", "401", "-1", "abc", "", "1.5"] {
        assert_eq!(parse_days(Some(raw)), Err(DAYS_REFUSAL), "days {raw}");
    }
}

#[test]
fn the_window_and_the_prune_cutoff_are_whole_days_back() {
    assert_eq!(window_start(10 * DAY_MS, 3), 7 * DAY_MS);
    assert_eq!(prune_cutoff(500 * DAY_MS), 100 * DAY_MS);
}

#[test]
fn a_summary_totals_its_rows() {
    let row = |count, first_ms| UsageRow {
        page: "/".into(),
        control: "x".into(),
        kind: "click".into(),
        count,
        days_used: 1,
        first_ms,
        last_ms: first_ms,
        live: 0,
    };
    let summary = UsageSummary::from_rows(10 * DAY_MS, 2, vec![row(3, 900), row(4, 500)]);
    assert_eq!(summary.events, 7);
    assert_eq!(summary.first_ms, Some(500));
    assert_eq!(summary.from_ms, 8 * DAY_MS);
    let empty = UsageSummary::from_rows(10, 1, vec![]);
    assert_eq!(empty.events, 0);
    assert_eq!(empty.first_ms, None);
}

/// The literal leptos-ui's `usage.rs` test `the_wire_matches_the_server`
/// pins for the client's serialization: the server must take it.
const CLIENT_WIRE: &str =
    r#"{"events":[{"ts_ms":5,"page":"/settings","control":"","kind":"page"}]}"#;

#[test]
fn the_clients_serialized_batch_parses() {
    let batch = parse_batch(CLIENT_WIRE.as_bytes(), 10).unwrap();
    assert_eq!(
        batch.events,
        vec![event(5, "/settings", "", UsageKind::Page)]
    );
}

#[test]
fn a_full_batch_of_the_longest_texts_fits_the_body_limit() {
    // rs-api's route limit (256 KiB) must take the largest valid batch:
    // 200 events, page and control at the cap in 4-byte characters.
    let long = "\u{1F600}".repeat(MAX_TEXT_CHARS);
    let batch = UsageBatch {
        events: vec![event(i64::MAX, &long, &long, UsageKind::Submit); MAX_EVENTS],
    };
    assert_eq!(check_batch(&batch), Ok(()));
    let bytes = serde_json::to_vec(&batch).unwrap().len();
    assert!(bytes < 256 * 1024, "{bytes} bytes");
}
