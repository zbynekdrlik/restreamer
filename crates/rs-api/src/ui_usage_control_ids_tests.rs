//! #457: every control of the dashboard carries its own `data-testid`.
//!
//! The usage log (`leptos-ui/src/usage.rs`) names a control by its
//! `data-testid`; a control without one is recorded as its bare `<tag>`
//! (or as a container's id), so its use cannot be told apart in the
//! summary. This scans every `view!` start tag in `leptos-ui/src` and
//! fails naming each control with no `data-testid`, and each other element
//! that handles a recorded event without the `data-usage` marker
//! (`breaks_the_rule`). It lives in rs-api (the crate serving the usage routes)
//! because `leptos-ui` is outside the workspace, so only a workspace test
//! runs in CI's `cargo test --workspace`.

use std::path::{Path, PathBuf};

/// The element names that are controls (`A` is leptos_router's link).
const CONTROL_TAGS: &[&str] = &["button", "input", "select", "textarea", "a", "A", "form"];

/// The attribute text of the start tag opened at `start` (just after the
/// tag name): up to the `>` that closes it at bracket depth 0, skipping
/// string literals and the `=>`/`->` arrows of closures.
fn start_tag_attrs(src: &str, start: usize) -> &str {
    let bytes = src.as_bytes();
    let mut depth = 0i32;
    let mut in_str = false;
    let mut i = start;
    while i < bytes.len() {
        let c = bytes[i];
        if in_str {
            if c == b'\\' {
                i += 2;
                continue;
            }
            if c == b'"' {
                in_str = false;
            }
        } else {
            match c {
                b'"' => in_str = true,
                b'(' | b'{' | b'[' => depth += 1,
                b')' | b'}' | b']' => depth -= 1,
                b'>' if depth == 0 && !matches!(bytes[i - 1], b'=' | b'-') => {
                    return &src[start..i];
                }
                _ => {}
            }
        }
        i += 1;
    }
    &src[start..]
}

/// The DOM events the usage log records; an element handling one of them
/// is a control.
const RECORDED_HANDLERS: &[&str] = &["on:click=", "on:change=", "on:input=", "on:submit="];

/// Whether the start tag `name` with attributes `attrs` breaks the rule:
/// - a control tag needs a `data-testid`;
/// - any other HTML element handling a recorded event is a control the
///   browser does not know as one (a clickable strip, a modal backdrop):
///   it needs a `data-testid` AND `data-usage="control"`, which is how
///   `usage.rs` finds it;
/// - except a container whose handler only stops propagation (a modal's
///   body), which is marked `data-usage="stop"` instead, so a click inside
///   it is not counted for the backdrop around it.
fn breaks_the_rule(name: &str, attrs: &str) -> bool {
    if CONTROL_TAGS.contains(&name) {
        return !attrs.contains("data-testid");
    }
    let html_element = name.starts_with(|c: char| c.is_ascii_lowercase());
    if !html_element || !RECORDED_HANDLERS.iter().any(|h| attrs.contains(h)) {
        return false;
    }
    if attrs.contains("data-usage=\"stop\"") && attrs.contains("stop_propagation()") {
        return false;
    }
    !(attrs.contains("data-testid") && attrs.contains("data-usage=\"control\""))
}

/// Every start tag in `src` that breaks [`breaks_the_rule`], as
/// `(line, tag)`. Test modules are skipped: clippy's
/// `items_after_test_module` keeps `#[cfg(test)]` last in a file.
fn controls_without_id(src: &str) -> Vec<(usize, String)> {
    let production = src.split("#[cfg(test)]").next().unwrap_or(src);
    let bytes = production.as_bytes();
    let mut missing = Vec::new();
    for (pos, _) in production.match_indices('<') {
        let name_len = production[pos + 1..]
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
            .count();
        let end = pos + 1 + name_len;
        // A tag name ends at whitespace, `/` or `>` (`a < b` has no name).
        if name_len == 0
            || !matches!(
                bytes.get(end),
                Some(b' ' | b'\n' | b'\r' | b'\t' | b'/' | b'>')
            )
        {
            continue;
        }
        let name = &production[pos + 1..end];
        if breaks_the_rule(name, start_tag_attrs(production, end)) {
            let line = production[..pos].matches('\n').count() + 1;
            missing.push((line, name.to_string()));
        }
    }
    missing
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap_or_else(|e| panic!("read {dir:?}: {e}")) {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn every_dashboard_control_has_a_data_testid() {
    let ui = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../leptos-ui/src");
    let mut files = Vec::new();
    rust_files(&ui, &mut files);
    files.sort();
    assert!(
        files.iter().any(|f| f.ends_with("components/header.rs")),
        "the scan must reach leptos-ui/src (looked in {ui:?})"
    );
    let mut gaps = Vec::new();
    let mut controls = 0usize;
    for file in &files {
        let src = std::fs::read_to_string(file).unwrap();
        controls += src.matches("<button").count();
        for (line, tag) in controls_without_id(&src) {
            let rel = file.strip_prefix(&ui).unwrap_or(file);
            gaps.push(format!("leptos-ui/src/{}:{line}: <{tag}>", rel.display()));
        }
    }
    assert!(
        controls > 20,
        "only {controls} buttons found: the scan is blind"
    );
    assert!(
        gaps.is_empty(),
        "every control needs its own data-testid, the usage log's name for it (#457):\n{}",
        gaps.join("\n")
    );
}

#[test]
fn the_scan_finds_a_control_without_an_id_and_passes_one_with() {
    let src = r##"
        view! {
            <button class="x" on:click=move |_| if a > b { go() }>"Go"</button>
            <button data-testid="ok" on:click=move |_| x.set(y => z)>"Ok"</button>
            <input
                type="text"
                prop:value=move || v.get()
                data-testid="name-input"
            />
            <A href="/settings">"Settings"</A>
            <audio src="x"></audio>
            <a data-testid=format!("row-{id}") href="#">"r"</a>
            <select on:change=move |ev| set(ev)>
            <div class="strip" on:click=open>"rate"</div>
            <div class="strip" data-testid="strip" on:click=open>"rate"</div>
            <div class="strip" data-testid="strip" data-usage="control" on:click=open>"ok"</div>
            <div class="modal" data-usage="stop" on:click=move |ev| ev.stop_propagation()>
            <div class="modal" on:click=move |ev| ev.stop_propagation()>
            <span class="plain">"no handler, no rule"</span>
            <Show when=move || a.get()>"component"</Show>
            let v: Vec<String> = Option<i64>::None;
        }
        #[cfg(test)]
        mod tests { fn f() { view! { <button>"test only"</button> } } }
    "##;
    assert_eq!(
        controls_without_id(src),
        vec![
            (3, "button".to_string()),
            (10, "A".to_string()),
            (13, "select".to_string()),
            (14, "div".to_string()),
            (15, "div".to_string()),
            (18, "div".to_string()),
        ]
    );
}
