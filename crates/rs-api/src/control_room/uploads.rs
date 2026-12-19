//! Files (thumbnails) the operator puts into a control room (#399): taken
//! from a dashboard message, stored on the box, and handed to the page.

use base64::Engine;
use serde_json::{Value, json};

/// The largest file the operator can put into a room (a thumbnail is a few MB).
pub const FILE_MAX: usize = 20 * 1024 * 1024;
/// How long an uploaded file stays on the box.
pub const UPLOAD_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(3600);

/// A file the dashboard sent into the room, and where it was dropped.
#[derive(Debug, PartialEq)]
pub struct Upload {
    pub name: String,
    pub bytes: Vec<u8>,
    pub x: f64,
    pub y: f64,
}

/// A safe file name for an uploaded file: one path component of ASCII
/// letters, digits, `.`, `_` and `-`, no leading dot, at most 80 bytes with
/// the end (the extension) kept.
pub fn upload_name(name: &str) -> String {
    let safe: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let safe = safe.trim_start_matches('.');
    // ASCII only by now, so any byte offset is a char boundary.
    let safe = &safe[safe.len().saturating_sub(80)..];
    if safe.is_empty() {
        "file".into()
    } else {
        safe.into()
    }
}

/// The file in a dashboard `{t:"file"}` message.
pub fn decode_file(v: &Value) -> Result<Upload, String> {
    let b64 = v["b64"].as_str().ok_or("chýba obsah súboru")?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|e| format!("poškodený súbor ({e})"))?;
    if bytes.is_empty() {
        return Err("prázdny súbor".into());
    }
    if bytes.len() > FILE_MAX {
        return Err(format!("súbor je väčší ako {} MB", FILE_MAX >> 20));
    }
    Ok(Upload {
        name: upload_name(v["name"].as_str().unwrap_or_default()),
        bytes,
        x: v["x"].as_f64().unwrap_or(0.0),
        y: v["y"].as_f64().unwrap_or(0.0),
    })
}

/// The CDP calls that put the file at `path` into the page: into the pending
/// file chooser `chooser`, else dropped on the page at (x, y).
pub fn file_actions(
    path: &str,
    chooser: Option<i64>,
    x: f64,
    y: f64,
) -> Vec<(&'static str, Value)> {
    if let Some(node) = chooser {
        return vec![(
            "DOM.setFileInputFiles",
            json!({ "files": [path], "backendNodeId": node }),
        )];
    }
    let data = json!({ "items": [], "files": [path], "dragOperationsMask": 1 });
    ["dragEnter", "dragOver", "drop"]
        .into_iter()
        .map(|t| {
            (
                "Input.dispatchDragEvent",
                json!({ "type": t, "x": x, "y": y, "data": data }),
            )
        })
        .collect()
}

/// An upload of this age is past `max_age` (exactly `max_age` still stays).
pub fn is_expired(age: std::time::Duration, max_age: std::time::Duration) -> bool {
    age > max_age
}

/// Delete uploaded files older than `max_age`. A missing directory is fine.
pub fn prune_uploads(dir: &std::path::Path, max_age: std::time::Duration) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| is_expired(age, max_age));
        if old && let Err(err) = std::fs::remove_file(e.path()) {
            tracing::warn!(
                "control rooms: cannot delete old upload {:?}: {err}",
                e.path()
            );
        }
    }
}

/// Write an uploaded file into `dir` under a unique name.
fn store_upload(dir: &std::path::Path, up: &Upload) -> std::io::Result<std::path::PathBuf> {
    std::fs::create_dir_all(dir)?;
    prune_uploads(dir, UPLOAD_MAX_AGE);
    let path = dir.join(format!("{}-{}", uuid::Uuid::new_v4().simple(), up.name));
    std::fs::write(&path, &up.bytes)?;
    Ok(path)
}

/// Put the file of a dashboard `{t:"file"}` message into the page (#399):
/// into the pending file chooser, else dropped where it was let go. Returns
/// the reply for the dashboard, `file-done` or `file-error`.
pub fn put_file(
    v: &Value,
    uploads: &std::path::Path,
    chooser: &std::sync::Mutex<Option<i64>>,
    call: &impl Fn(&str, Value),
    tab: &str,
) -> Value {
    let up = match decode_file(v) {
        Ok(up) => up,
        Err(e) => {
            tracing::warn!("control rooms: tab {tab}: file refused: {e}");
            return json!({ "t": "file-error", "error": e });
        }
    };
    let path = match store_upload(uploads, &up) {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(
                "control rooms: tab {tab}: cannot store {} in {uploads:?}: {e}",
                up.name
            );
            return json!({ "t": "file-error", "error": format!("súbor sa nedal uložiť ({e})") });
        }
    };
    let node = chooser.lock().unwrap_or_else(|p| p.into_inner()).take();
    let how = if node.is_some() { "chooser" } else { "drop" };
    tracing::info!(
        "control rooms: tab {tab}: {} ({} bytes) into the page by {how}",
        up.name,
        up.bytes.len()
    );
    for (method, params) in file_actions(&path.to_string_lossy(), node, up.x, up.y) {
        call(method, params);
    }
    json!({ "t": "file-done", "name": up.name, "how": how })
}
