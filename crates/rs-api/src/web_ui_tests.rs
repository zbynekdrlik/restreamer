use super::*;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use tower::util::ServiceExt;

const HASHED_JS: &str = "/leptos-ui-56a79e7fdffc5998.js";
const HASHED_WASM: &str = "/leptos-ui-f6b2c5d08486b686_bg.wasm";
const SNIPPET: &str = "/snippets/leptos-ui-4a6004665b7d8d6e/inline0.js";

/// A dashboard as trunk builds it.
fn www() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("snippets/leptos-ui-4a6004665b7d8d6e")).unwrap();
    for (path, text) in [
        ("/index.html", "<html>dashboard</html>"),
        (HASHED_JS, "js"),
        (HASHED_WASM, "wasm"),
        ("/style-6b781aa0ff765823.css", "css"),
        (SNIPPET, "snippet"),
        ("/sw.js", "sw"),
        ("/manifest.json", "{}"),
    ] {
        std::fs::write(dir.path().join(&path[1..]), text).unwrap();
    }
    dir
}

/// Status, `Cache-Control` and body of one GET.
async fn get(path: &str) -> (StatusCode, String, String) {
    let dir = www();
    let req = Request::get(path).body(Body::empty()).unwrap();
    let resp = service(dir.path()).oneshot(req).await.unwrap();
    let cache = resp
        .headers()
        .get(header::CACHE_CONTROL)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    let status = resp.status();
    let body = to_bytes(resp.into_body(), 1024).await.unwrap();
    (status, cache, String::from_utf8(body.to_vec()).unwrap())
}

/// #248: after an upgrade the next load must fetch the new page.
#[tokio::test]
async fn pages_are_checked_for_a_new_version_on_every_load() {
    for path in ["/", "/index.html", "/settings", "/uploads"] {
        let (status, cache, body) = get(path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(cache, "no-cache", "{path}");
        assert_eq!(body, "<html>dashboard</html>", "{path}");
    }
}

#[tokio::test]
async fn files_with_a_content_hash_are_kept_for_good() {
    for path in [HASHED_JS, HASHED_WASM, "/style-6b781aa0ff765823.css"] {
        let (status, cache, _) = get(path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(cache, "public, max-age=31536000, immutable", "{path}");
    }
}

/// The hash of a snippet is in its FOLDER and names the crate, not the content.
#[tokio::test]
async fn files_without_a_content_hash_are_checked_on_every_load() {
    for path in ["/sw.js", "/manifest.json", SNIPPET] {
        let (status, cache, _) = get(path).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(cache, "no-cache", "{path}");
    }
}

/// #248: an old page asking for its old script must get an error, not HTML.
#[tokio::test]
async fn a_missing_script_or_style_is_not_found() {
    for path in [
        "/leptos-ui-0000000000000000.js",
        "/leptos-ui-0000000000000000_bg.wasm",
        "/style-0000000000000000.css",
        "/snippets/leptos-ui-0000000000000000/inline0.js",
    ] {
        let (status, cache, body) = get(path).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(cache, "no-cache", "{path}");
        assert_eq!(body, "", "{path}");
    }
}

#[test]
fn only_a_hash_in_the_file_name_counts() {
    assert!(has_content_hash(HASHED_JS));
    assert!(has_content_hash(HASHED_WASM));
    assert!(!has_content_hash(SNIPPET));
    assert!(!has_content_hash("/sw.js"));
    // Too short, too long, not hexadecimal.
    assert!(!has_content_hash("/app-56a79e7fdffc599.js"));
    assert!(!has_content_hash("/app-56a79e7fdffc59981.js"));
    assert!(!has_content_hash("/app-services-fallback.js"));
    assert!(!has_content_hash("/app-56a79e7fdffc599z.js"));
}

/// A page of the app whose name looks like a hash is still a page.
#[tokio::test]
async fn a_page_is_never_kept_for_good() {
    let (status, cache, _) = get("/event-56a79e7fdffc5998").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cache, "no-cache");
}

/// Only the file itself is kept, never an error in its place.
#[test]
fn an_error_is_never_kept_for_good() {
    let rule = |status: StatusCode| {
        let resp = with_cache_rule(HASHED_JS, status.into_response());
        resp.headers()[header::CACHE_CONTROL].clone()
    };
    assert_eq!(rule(StatusCode::OK), KEEP);
    assert_eq!(rule(StatusCode::NOT_MODIFIED), KEEP);
    assert_eq!(rule(StatusCode::NOT_FOUND), ASK);
    assert_eq!(rule(StatusCode::INTERNAL_SERVER_ERROR), ASK);
}
