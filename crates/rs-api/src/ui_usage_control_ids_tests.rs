//! #457: every control of the dashboard carries its own `data-testid`.
//!
//! The usage log (`leptos-ui/src/usage.rs`) names a control by its nearest
//! `data-testid`; a control without one is recorded as its bare `<tag>`
//! (or as a container's id), so its use cannot be told apart in the
//! summary. This scans every `view!` start tag of a control in
//! `leptos-ui/src` and fails naming each one with no `data-testid`
//! attribute. It lives in rs-api (the crate serving the usage routes)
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

/// Every control start tag in `src` without a `data-testid`, as
/// `(line, tag)`. Test modules are skipped: clippy's
/// `items_after_test_module` keeps `#[cfg(test)]` last in a file.
fn controls_without_id(src: &str) -> Vec<(usize, String)> {
    let production = src.split("#[cfg(test)]").next().unwrap_or(src);
    let bytes = production.as_bytes();
    let mut missing = Vec::new();
    for (pos, _) in production.match_indices('<') {
        for tag in CONTROL_TAGS {
            let end = pos + 1 + tag.len();
            if production.get(pos + 1..end) != Some(*tag) {
                continue;
            }
            // The name must end here (`<a ` yes, `<audio` / `<A2` no).
            if !matches!(
                bytes.get(end),
                Some(b' ' | b'\n' | b'\r' | b'\t' | b'/' | b'>')
            ) {
                continue;
            }
            if !start_tag_attrs(production, end).contains("data-testid") {
                let line = production[..pos].matches('\n').count() + 1;
                missing.push((line, (*tag).to_string()));
            }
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
        ]
    );
}
