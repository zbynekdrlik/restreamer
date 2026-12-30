//! Serves the dashboard's files from disk, with the cache rules a browser
//! needs across an automatic upgrade (#248).

use std::path::Path;

use axum::Router;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use tower::util::ServiceExt;
use tower_http::services::{ServeDir, ServeFile};

/// The name changes with the content, so the file never does.
const KEEP: HeaderValue = HeaderValue::from_static("public, max-age=31536000, immutable");
/// Stored, but asked about on every load (a 304 costs next to nothing).
const ASK: HeaderValue = HeaderValue::from_static("no-cache");

/// The dashboard in `www_dir`: every path without a file of its own is a page
/// of the app and gets `index.html`, except a script or a style. An old page
/// that asks for its old script must see an error, not HTML.
pub(crate) fn service(www_dir: &Path) -> Router {
    let files = ServeDir::new(www_dir);
    let pages = files
        .clone()
        .fallback(ServeFile::new(www_dir.join("index.html")));
    Router::new().fallback(move |req: Request| async move {
        let path = req.uri().path().to_string();
        let resp = if is_code(&path) {
            files.oneshot(req).await.into_response()
        } else {
            pages.oneshot(req).await.into_response()
        };
        with_cache_rule(&path, resp)
    })
}

/// A file the page loads by name to run or to style itself.
fn is_code(path: &str) -> bool {
    [".js", ".wasm", ".css"].iter().any(|e| path.ends_with(e))
}

/// True when the FILE name carries trunk's content hash, as in
/// `leptos-ui-56a79e7fdffc5998.js` and `leptos-ui-f6b2c5d08486b686_bg.wasm`.
/// The hash in a snippet's folder names the crate, not the content.
fn has_content_hash(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or_default();
    let stem = name.split('.').next().unwrap_or_default();
    let stem = stem.strip_suffix("_bg").unwrap_or(stem);
    stem.rsplit_once('-')
        .is_some_and(|(_, h)| h.len() == 16 && h.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn with_cache_rule(path: &str, mut resp: Response) -> Response {
    // Never an error: a browser would keep it in place of the file.
    let status = resp.status();
    let served = status.is_success() || status == StatusCode::NOT_MODIFIED;
    let rule = if served && is_code(path) && has_content_hash(path) {
        KEEP
    } else {
        ASK
    };
    resp.headers_mut().insert(header::CACHE_CONTROL, rule);
    resp
}

#[cfg(test)]
#[path = "web_ui_tests.rs"]
mod tests;
