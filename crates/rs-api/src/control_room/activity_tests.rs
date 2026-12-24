use serde_json::json;

use super::*;

fn press(v: serde_json::Value) -> Option<String> {
    from_binding(&json!(v.to_string()))
}

#[test]
fn a_press_names_the_control_its_state_and_where() {
    assert_eq!(
        press(
            json!({"k": "press", "x": 812.4, "y": 64, "tag": "ytcp-button",
                     "text": "Go live", "disabled": true})
        ),
        Some(r#"viewer pressed "Go live" (ytcp-button, disabled) at 812,64 (#466)"#.into())
    );
    assert_eq!(
        press(json!({"k": "press", "x": 5, "y": 6, "tag": "button",
                     "text": "End Stream", "disabled": false})),
        Some(r#"viewer pressed "End Stream" (button) at 5,6 (#466)"#.into())
    );
}

#[test]
fn a_press_without_coordinates_is_logged_at_minus_one() {
    // The hook reports where the viewer pressed; a report without the
    // point must not pass for a press near the top-left corner.
    assert_eq!(
        press(json!({"k": "press", "tag": "button", "text": "Go live"})),
        Some(r#"viewer pressed "Go live" (button) at -1,-1 (#466)"#.into())
    );
}

#[test]
fn dialogs_opening_and_closing_are_logged() {
    assert_eq!(
        press(json!({"k": "dialog", "text": "Something went wrong"})),
        Some(r#"page shows "Something went wrong" (#466)"#.into())
    );
    assert_eq!(
        press(json!({"k": "dialog-closed", "text": "Something went wrong"})),
        Some(r#"page closed "Something went wrong" (#466)"#.into())
    );
}

#[test]
fn a_page_can_never_forge_a_log_line() {
    // The page's own JS can call the binding with anything.
    let line = press(json!({"k": "press", "x": 1, "y": 2,
                            "tag": "a\nINFO fake line", "text": "x\"\nERROR forged"}))
    .unwrap();
    assert!(!line.contains('\n'), "one line, always: {line}");
    assert!(
        line.contains(r#""x\"\nERROR forged""#),
        "text quoted with escapes: {line}"
    );
    assert!(
        line.contains("(aINFOfakeline)"),
        "tag reduced to [a-z0-9-]: {line}"
    );

    let long = "é".repeat(1000);
    let line = press(json!({"k": "dialog", "text": long})).unwrap();
    assert_eq!(line.matches('é').count(), 300, "text cut at 300 chars");
}

#[test]
fn anything_else_is_not_logged() {
    assert_eq!(press(json!({"k": "key", "text": "hunter2"})), None);
    assert_eq!(press(json!({"text": "no kind"})), None);
    assert_eq!(from_binding(&json!("not json")), None);
    assert_eq!(from_binding(&json!(42)), None);
    let huge = json!({"k": "dialog", "text": "a".repeat(5000)}).to_string();
    assert_eq!(
        from_binding(&json!(huge)),
        None,
        "an oversize report is dropped"
    );
}

#[test]
fn a_native_dialog_is_logged_as_blocking_the_page() {
    assert_eq!(
        from_js_dialog(&json!({"type": "beforeunload", "message": "Leave site?"})),
        r#"page opened a native beforeunload dialog "Leave site?" (#466): the page waits for it"#
    );
}

#[test]
fn the_hook_reports_through_the_binding_and_never_keys_or_values() {
    let src = activity_hook_source();
    assert!(src.contains(ACTIVITY_BINDING), "the hook calls the binding");
    assert!(!src.contains("BINDING("), "the placeholder is replaced");
    for banned in ["keydown", "keyup", "keypress", ".value"] {
        assert!(!src.contains(banned), "the hook must not read {banned}");
    }
}

#[test]
fn the_relay_turns_page_reports_into_log_lines() {
    use super::super::relay::{PageOut, page_to_client};
    let called = |name: &str, payload: &str| {
        json!({"method": "Runtime.bindingCalled",
               "params": {"name": name, "payload": payload, "executionContextId": 1}})
    };
    let report = json!({"k": "dialog", "text": "Stream not live"}).to_string();
    assert_eq!(
        page_to_client(&called(ACTIVITY_BINDING, &report)),
        PageOut::Log(r#"page shows "Stream not live" (#466)"#.into())
    );
    assert_eq!(
        page_to_client(&called(ACTIVITY_BINDING, "junk")),
        PageOut::Ignore
    );
    assert_eq!(
        page_to_client(&called("__someOtherBinding", &report)),
        PageOut::Ignore,
        "only the activity binding writes activity lines"
    );
    assert_eq!(
        page_to_client(&json!({"method": "Page.javascriptDialogOpening",
                               "params": {"type": "confirm", "message": "Sure?"}})),
        PageOut::Log(
            r#"page opened a native confirm dialog "Sure?" (#466): the page waits for it"#.into()
        )
    );
}
