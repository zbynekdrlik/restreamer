//! #457: the dashboard records how it is used (airuleset fleet rule "UI
//! usage data drives UI layout"). ONE capture-phase listener on `document`
//! for each of click / change / submit, so every control is covered, a new
//! one too, with no per-component code; plus a `page` event per route
//! change. The server side is rs-core `ui_usage` + rs-api
//! `ui_usage_handlers`; the reference design is songplayer's #256.
//!
//! - An event names its page (the router path), its control, its kind and
//!   `Date.now()`. The control is the nearest element that is one
//!   ([`CONTROL_SELECTOR`]: a native control, or an element marked
//!   `data-usage="control"`), named by its `data-testid` (else `<tag>`).
//!   Every control carries its own id: rs-api `ui_usage_control_ids_tests`
//!   fails one without. A click outside any control is not recorded, nor
//!   one inside a `data-usage="stop"` container (a modal's body) that sits
//!   within a marked control (its backdrop).
//! - A click on a `<label>` of a control is not recorded: the browser
//!   clicks the control itself next, and that click is.
//! - A page view counts only once a person used this page life (a click,
//!   change, submit or key press) and while the page can be seen (visible
//!   and focused); until then it is owed. The operator window (Tauri) and
//!   the stream-pp kiosk load the dashboard visible and focused at every
//!   start, CI restarts included: without the input gate each restart
//!   would count a view nobody made.
//! - Events wait in a buffer and go to `POST /api/v1/ui-usage` every 10 s
//!   when there are any, at once when 200 are waiting, and by
//!   `navigator.sendBeacon` when the page is hidden.
//! - Nothing is installed in an automated session (`navigator.webdriver`,
//!   which every Playwright run sets, CI's included) or in a browser with
//!   the `restreamer_no_usage` localStorage key.
//! - A send that fails is dropped: the log is statistics, so this module
//!   shows nothing to the operator.
//!
//! Installed once by [`UsageLog`], which sits inside the root `<Router>`
//! and never unmounts, so the listeners live for the page's life.

use std::cell::RefCell;

use leptos::prelude::*;
use leptos_router::hooks::use_location;
use serde::Serialize;
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;

/// The client sends what it recorded this often, when it recorded anything.
const FLUSH_EVERY_MS: u32 = 10_000;

/// A buffer this full is sent at once (the server takes at most 200).
const MAX_EVENTS: usize = 200;

/// A page or a control is clipped to this many characters (the server
/// refuses a longer one, and with it the whole batch).
const MAX_TEXT_CHARS: usize = 120;

/// The elements an event is counted on: native controls, plus the
/// elements the dashboard marks as controls (a clickable strip, a modal
/// backdrop).
const CONTROL_SELECTOR: &str =
    "button, a, input, select, textarea, form, summary, [data-usage=control]";

/// The localStorage key that turns the log off in one browser (any value).
pub const NO_USAGE_KEY: &str = "restreamer_no_usage";

/// What the operator did (the DOM event name on the wire).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum UsageKind {
    Click,
    Change,
    Submit,
    Page,
}

impl UsageKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Click => "click",
            Self::Change => "change",
            Self::Submit => "submit",
            Self::Page => "page",
        }
    }
}

/// One recorded use (the wire shape of rs-core `ui_usage::UsageEvent`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UsageEvent {
    pub ts_ms: i64,
    pub page: String,
    pub control: String,
    pub kind: UsageKind,
}

impl UsageEvent {
    /// An event with page and control clipped, so one long id never makes
    /// the server refuse the whole batch.
    pub fn new(ts_ms: i64, page: &str, control: &str, kind: UsageKind) -> Self {
        Self {
            ts_ms,
            page: clip(page),
            control: clip(control),
            kind,
        }
    }
}

/// One POST.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UsageBatch {
    pub events: Vec<UsageEvent>,
}

/// `text`'s first [`MAX_TEXT_CHARS`] characters.
pub fn clip(text: &str) -> String {
    text.chars().take(MAX_TEXT_CHARS).collect()
}

/// Whether this browser records nothing: an automated session or one
/// carrying the [`NO_USAGE_KEY`] key.
pub fn excluded(webdriver: bool, no_usage_key: Option<&str>) -> bool {
    webdriver || no_usage_key.is_some()
}

/// The control an event names: the nearest `data-testid`, else the
/// element's own tag as `<tag>` (lower case), so a gap in the ids shows up
/// in the summary instead of vanishing.
pub fn control_name(testid: Option<&str>, tag: &str) -> String {
    match testid.filter(|id| !id.is_empty()) {
        Some(id) => clip(id),
        None => clip(&format!("<{}>", tag.to_ascii_lowercase())),
    }
}

/// The events not sent yet.
#[derive(Debug, Default)]
pub struct UsageBuffer {
    events: Vec<UsageEvent>,
}

impl UsageBuffer {
    /// Record `event`; a buffer that reaches [`MAX_EVENTS`] is handed back
    /// whole, to be sent at once.
    pub fn push(&mut self, event: UsageEvent) -> Option<UsageBatch> {
        self.events.push(event);
        if self.events.len() >= MAX_EVENTS {
            return self.take();
        }
        None
    }

    /// Everything recorded since the last batch, or none.
    pub fn take(&mut self) -> Option<UsageBatch> {
        if self.events.is_empty() {
            return None;
        }
        Some(UsageBatch {
            events: std::mem::take(&mut self.events),
        })
    }
}

/// Which page views are recorded: a page a PERSON looks at. A view is owed
/// from the route change until the page can be seen AND a person has used
/// this page life (any click, change, submit or key press); then it is
/// recorded once. A window that loads by itself (the operator window at
/// every Restreamer start) records nothing until someone touches it.
#[derive(Debug, Default)]
pub struct PageViews {
    owed: bool,
    used: bool,
}

impl PageViews {
    /// The shown page changed; `seen` = the operator can see it now.
    /// Whether to record its view now.
    pub fn changed(&mut self, seen: bool) -> bool {
        self.owed = true;
        self.take_due(seen)
    }

    /// The page may have come into view. Whether the owed view is recorded
    /// now.
    pub fn came_into_view(&mut self, seen: bool) -> bool {
        self.take_due(seen)
    }

    /// A person used the page. Whether the owed view is recorded now
    /// (before the use itself).
    pub fn used(&mut self, seen: bool) -> bool {
        self.used = true;
        self.take_due(seen)
    }

    fn take_due(&mut self, seen: bool) -> bool {
        let due = self.owed && self.used && seen;
        if due {
            self.owed = false;
        }
        due
    }
}

thread_local! {
    static BUFFER: RefCell<UsageBuffer> = RefCell::new(UsageBuffer::default());
    static VIEWS: RefCell<PageViews> = RefCell::new(PageViews::default());
}

/// Installs the usage log. Place it once inside the root `<Router>`.
#[component]
pub fn UsageLog() -> impl IntoView {
    let pathname = use_location().pathname;
    if !excluded(webdriver(), no_usage_key().as_deref()) {
        install(pathname);
    }
}

fn install(pathname: Memo<String>) {
    let Some(window) = web_sys::window() else {
        return;
    };
    let Some(document) = window.document() else {
        return;
    };
    for kind in [UsageKind::Click, UsageKind::Change, UsageKind::Submit] {
        let listener = Closure::wrap(Box::new(move |ev: web_sys::Event| {
            record_use(pathname);
            record_target(kind, &ev, pathname);
        }) as Box<dyn FnMut(web_sys::Event)>);
        // Capture phase: recorded before the control's own handler runs, so
        // a click that changes the page names the page it was made on.
        let _ = document.add_event_listener_with_callback_and_bool(
            kind.as_str(),
            listener.as_ref().unchecked_ref(),
            true,
        );
        listener.forget();
    }
    // A key press is a use too (it is not recorded as a control use).
    let on_key = Closure::wrap(Box::new(move |_ev: web_sys::Event| {
        record_use(pathname);
    }) as Box<dyn FnMut(web_sys::Event)>);
    let _ = document.add_event_listener_with_callback_and_bool(
        "keydown",
        on_key.as_ref().unchecked_ref(),
        true,
    );
    on_key.forget();
    let on_visibility = Closure::wrap(Box::new(move |_ev: web_sys::Event| {
        if page_hidden() {
            send_beacon();
        } else {
            record_owed_view(pathname);
        }
    }) as Box<dyn FnMut(web_sys::Event)>);
    let _ = document.add_event_listener_with_callback(
        "visibilitychange",
        on_visibility.as_ref().unchecked_ref(),
    );
    on_visibility.forget();
    let on_focus = Closure::wrap(Box::new(move |_ev: web_sys::Event| {
        record_owed_view(pathname);
    }) as Box<dyn FnMut(web_sys::Event)>);
    let _ = window.add_event_listener_with_callback("focus", on_focus.as_ref().unchecked_ref());
    on_focus.forget();
    crate::utils::interval_until_disposed(FLUSH_EVERY_MS, send_buffered);
    // One `page` event per route change; the first run is the page the
    // load opened.
    Effect::new(move |previous: Option<String>| -> String {
        let shown = pathname.get();
        if previous.as_ref() != Some(&shown)
            && VIEWS.with(|views| views.borrow_mut().changed(seen()))
        {
            record(UsageEvent::new(now_ms(), &shown, "", UsageKind::Page));
        }
        shown
    });
}

/// `navigator.webdriver === true` (read by name: this web-sys build has no
/// binding for it).
fn webdriver() -> bool {
    web_sys::window().is_some_and(|w| {
        js_sys::Reflect::get(&w.navigator(), &"webdriver".into())
            .is_ok_and(|value| value.as_bool() == Some(true))
    })
}

fn no_usage_key() -> Option<String> {
    let storage = web_sys::window()?.local_storage().ok()??;
    storage.get_item(NO_USAGE_KEY).ok()?
}

fn now_ms() -> i64 {
    js_sys::Date::now() as i64
}

fn page_hidden() -> bool {
    web_sys::window()
        .and_then(|w| w.document())
        .is_some_and(|d| d.hidden())
}

/// Whether the operator can see the page now: visible and focused.
fn seen() -> bool {
    web_sys::window()
        .and_then(|w| w.document())
        .is_some_and(|d| !d.hidden() && d.has_focus().unwrap_or(false))
}

fn record_owed_view(pathname: Memo<String>) {
    if VIEWS.with(|views| views.borrow_mut().came_into_view(seen())) {
        record_page_view(pathname);
    }
}

/// A person used the page: the view it owes goes first.
fn record_use(pathname: Memo<String>) {
    if VIEWS.with(|views| views.borrow_mut().used(seen())) {
        record_page_view(pathname);
    }
}

fn record_page_view(pathname: Memo<String>) {
    if let Some(shown) = pathname.try_get_untracked() {
        record(UsageEvent::new(now_ms(), &shown, "", UsageKind::Page));
    }
}

/// The control an event on `element` counts for: the nearest
/// [`CONTROL_SELECTOR`] match, unless a `data-usage="stop"` container lies
/// between them (a click in a modal's body is not one on its backdrop).
fn control_of(element: &web_sys::Element) -> Option<web_sys::Element> {
    let control = element.closest(CONTROL_SELECTOR).ok().flatten()?;
    let stop = element.closest("[data-usage=stop]").ok().flatten();
    if stop.is_some_and(|stop| stop != control && control.contains(Some(stop.unchecked_ref()))) {
        return None;
    }
    Some(control)
}

/// A click inside a `<label>` that labels a control, other than on the
/// control itself: the browser clicks the control next.
fn is_label_relay(element: &web_sys::Element) -> bool {
    let Some(label) = element
        .closest("label")
        .ok()
        .flatten()
        .and_then(|l| l.dyn_into::<web_sys::HtmlLabelElement>().ok())
    else {
        return false;
    };
    label
        .control()
        .is_some_and(|control| !control.contains(Some(element.unchecked_ref())))
}

fn record_target(kind: UsageKind, ev: &web_sys::Event, pathname: Memo<String>) {
    let Some(element) = ev
        .target()
        .and_then(|target| target.dyn_into::<web_sys::Element>().ok())
    else {
        return;
    };
    if kind == UsageKind::Click && is_label_relay(&element) {
        return;
    }
    let Some(control) = control_of(&element) else {
        return;
    };
    let testid = control
        .closest("[data-testid]")
        .ok()
        .flatten()
        .and_then(|found| found.get_attribute("data-testid"));
    let control = control_name(testid.as_deref(), &control.tag_name());
    let Some(shown) = pathname.try_get_untracked() else {
        return;
    };
    record(UsageEvent::new(now_ms(), &shown, &control, kind));
}

fn record(event: UsageEvent) {
    let full = BUFFER.with(|buffer| buffer.borrow_mut().push(event));
    if let Some(batch) = full {
        send(batch);
    }
}

fn send_buffered() {
    if let Some(batch) = BUFFER.with(|buffer| buffer.borrow_mut().take()) {
        send(batch);
    }
}

fn ingest_url() -> String {
    format!("{}/ui-usage", crate::api::api_base())
}

fn send(batch: UsageBatch) {
    leptos::task::spawn_local(async move {
        if let Ok(request) = gloo_net::http::Request::post(&ingest_url()).json(&batch) {
            // A lost batch is statistics, never an error to show.
            let _ = request.send().await;
        }
    });
}

/// The page is being hidden (closed, or another tab): hand what is waiting
/// to the browser, which sends it even after the page is gone.
fn send_beacon() {
    let Some(batch) = BUFFER.with(|buffer| buffer.borrow_mut().take()) else {
        return;
    };
    let Ok(body) = serde_json::to_string(&batch) else {
        return;
    };
    if let Some(window) = web_sys::window() {
        let _ = window
            .navigator()
            .send_beacon_with_opt_str(&ingest_url(), Some(body.as_str()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(control: &str) -> UsageEvent {
        UsageEvent::new(1, "/", control, UsageKind::Click)
    }

    #[test]
    fn a_control_is_its_testid_else_its_tag() {
        assert_eq!(control_name(Some("nav-settings"), "A"), "nav-settings");
        assert_eq!(control_name(None, "BUTTON"), "<button>");
        assert_eq!(control_name(Some(""), "SELECT"), "<select>");
        assert_eq!(
            control_name(Some(&"x".repeat(300)), "A").len(),
            MAX_TEXT_CHARS
        );
    }

    #[test]
    fn automation_and_the_opt_out_key_exclude_the_browser() {
        assert!(!excluded(false, None));
        assert!(excluded(true, None));
        assert!(excluded(false, Some("")));
    }

    #[test]
    fn the_wire_matches_the_server() {
        let batch = UsageBatch {
            events: vec![UsageEvent::new(5, "/settings", "", UsageKind::Page)],
        };
        assert_eq!(
            serde_json::to_string(&batch).unwrap(),
            r#"{"events":[{"ts_ms":5,"page":"/settings","control":"","kind":"page"}]}"#
        );
    }

    #[test]
    fn the_buffer_sends_when_full_and_on_take() {
        let mut buffer = UsageBuffer::default();
        assert_eq!(buffer.take(), None);
        for _ in 0..MAX_EVENTS - 1 {
            assert_eq!(buffer.push(ev("a")), None);
        }
        let full = buffer.push(ev("a")).expect("a full buffer is sent");
        assert_eq!(full.events.len(), MAX_EVENTS);
        assert_eq!(buffer.take(), None);
        buffer.push(ev("b"));
        assert_eq!(buffer.take().unwrap().events, vec![ev("b")]);
    }

    #[test]
    fn a_page_view_is_owed_until_a_person_used_the_page() {
        let mut views = PageViews::default();
        // The window loads visible and focused, nobody touches it.
        assert!(!views.changed(true));
        assert!(!views.came_into_view(true));
        // The first use records the owed view, once.
        assert!(views.used(true));
        assert!(!views.used(true));
        assert!(!views.came_into_view(true));
        // After a use, a route change records at once.
        assert!(views.changed(true));
    }

    #[test]
    fn a_page_view_is_owed_until_it_can_be_seen() {
        let mut views = PageViews::default();
        assert!(!views.used(false));
        assert!(!views.changed(false));
        assert!(!views.came_into_view(false));
        assert!(views.came_into_view(true));
        assert!(!views.came_into_view(true), "recorded once");
    }
}
