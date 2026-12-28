//! Serves the dashboard's files from disk.

use std::path::Path;

use axum::Router;
use tower_http::services::{ServeDir, ServeFile};

/// The dashboard in `www_dir`: every path without a file of its own is a page
/// of the app and gets `index.html`.
pub(crate) fn service(www_dir: &Path) -> Router {
    let index = www_dir.join("index.html");
    Router::new().fallback_service(ServeDir::new(www_dir).fallback(ServeFile::new(index)))
}

#[cfg(test)]
#[path = "web_ui_tests.rs"]
mod tests;
