//! What the operator pressed in a room and what the page showed (#466).
//!
//! The PP crew "could not press Go live" in a room on 16.12.2026, and the
//! log could not say what they pressed or what Studio answered. The relay
//! installs `activity_hook.js` in every room page; the hook reports the
//! viewer's presses and the page's dialogs, alerts and toasts through
//! [`ACTIVITY_BINDING`], and the relay writes one log line per report. A
//! native page dialog (`alert`, `confirm`, `beforeunload`) blocks the page
//! and comes as `Page.javascriptDialogOpening`. Typed keys and field values
//! are never reported: a sign-in page has a password.

use serde_json::Value;

/// The page binding the activity hook reports through.
pub const ACTIVITY_BINDING: &str = "__restreamerActivity";
/// The longest report the relay reads, in bytes.
const PAYLOAD_MAX: usize = 4096;
/// The longest text a log line carries, in chars.
const TEXT_MAX: usize = 300;

/// The hook, calling [`ACTIVITY_BINDING`].
pub fn activity_hook_source() -> String {
    include_str!("activity_hook.js").replace("BINDING", ACTIVITY_BINDING)
}

/// Text from the page for a log line: at most [`TEXT_MAX`] chars, and
/// quoted with escapes, so a page can never forge a line of its own.
fn quoted(v: &Value) -> String {
    let text: String = v
        .as_str()
        .unwrap_or_default()
        .chars()
        .take(TEXT_MAX)
        .collect();
    format!("{text:?}")
}

/// The log line for one hook report, `None` for anything else.
pub fn from_binding(payload: &Value) -> Option<String> {
    let raw = payload.as_str().filter(|p| p.len() <= PAYLOAD_MAX)?;
    let v: Value = serde_json::from_str(raw).ok()?;
    match v["k"].as_str()? {
        "press" => {
            let tag: String = v["tag"]
                .as_str()
                .unwrap_or_default()
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
                .take(40)
                .collect();
            let state = if v["disabled"] == true {
                ", disabled"
            } else {
                ""
            };
            let at = |k: &str| v[k].as_f64().unwrap_or(-1.0).round() as i64;
            Some(format!(
                "viewer pressed {} ({tag}{state}) at {},{} (#466)",
                quoted(&v["text"]),
                at("x"),
                at("y")
            ))
        }
        "dialog" => Some(format!("page shows {} (#466)", quoted(&v["text"]))),
        "dialog-closed" => Some(format!("page closed {} (#466)", quoted(&v["text"]))),
        _ => None,
    }
}

/// The log line for a native page dialog (`Page.javascriptDialogOpening`).
/// It blocks the page until it is answered.
pub fn from_js_dialog(params: &Value) -> String {
    let kind: String = params["type"]
        .as_str()
        .unwrap_or_default()
        .chars()
        .filter(char::is_ascii_alphabetic)
        .take(20)
        .collect();
    format!(
        "page opened a native {kind} dialog {} (#466): the page waits for it",
        quoted(&params["message"])
    )
}

#[cfg(test)]
#[path = "activity_tests.rs"]
mod tests;
