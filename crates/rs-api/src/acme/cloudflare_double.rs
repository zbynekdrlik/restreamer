//! A local double of the Cloudflare DNS API: zones by name, TXT records
//! kept in memory, bearer token checked, calls counted. The ACME tests
//! read its records the way the CA's check reads DNS.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{delete, get};
use axum::{Json, Router};
use serde_json::{Value, json};

/// What the double holds.
#[derive(Default)]
pub struct Api {
    /// Zone name → id.
    pub zones: BTreeMap<String, String>,
    /// Record id → (name, content, comment).
    pub records: BTreeMap<String, (String, String, String)>,
    /// Every call: `METHOD path`.
    pub calls: Vec<String>,
    /// The token it accepts.
    pub token: String,
    /// Answer every call with this status and error (a failing API).
    pub fail: Option<(u16, String)>,
    next_id: u64,
}

pub type Shared = Arc<Mutex<Api>>;

fn answer(ok: bool, result: Value, status: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
    let errors = if ok {
        json!([])
    } else {
        json!([{"code": 1000, "message": message}])
    };
    (
        status,
        Json(json!({"success": ok, "errors": errors, "result": result})),
    )
}

/// The check every call passes first: the token, then a forced failure.
fn gate(api: &mut Api, headers: &HeaderMap, call: String) -> Option<(StatusCode, Json<Value>)> {
    api.calls.push(call);
    let bearer = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if bearer != format!("Bearer {}", api.token) {
        return Some(answer(
            false,
            Value::Null,
            StatusCode::FORBIDDEN,
            "Authentication error",
        ));
    }
    api.fail.clone().map(|(status, message)| {
        answer(
            false,
            Value::Null,
            StatusCode::from_u16(status).unwrap(),
            &message,
        )
    })
}

async fn zones_route(
    State(api): State<Shared>,
    headers: HeaderMap,
    Query(q): Query<BTreeMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    let mut api = api.lock().unwrap();
    let name = q.get("name").cloned().unwrap_or_default();
    if let Some(refused) = gate(&mut api, &headers, format!("GET /zones?name={name}")) {
        return refused;
    }
    let found: Vec<Value> = api
        .zones
        .get(&name)
        .map(|id| json!({"id": id, "name": name}))
        .into_iter()
        .collect();
    answer(true, json!(found), StatusCode::OK, "")
}

async fn list_or_add(
    State(api): State<Shared>,
    Path(zone): Path<String>,
    headers: HeaderMap,
    method: axum::http::Method,
    Query(q): Query<BTreeMap<String, String>>,
    body: Option<Json<Value>>,
) -> (StatusCode, Json<Value>) {
    let mut api = api.lock().unwrap();
    if let Some(refused) = gate(
        &mut api,
        &headers,
        format!("{method} /zones/{zone}/dns_records"),
    ) {
        return refused;
    }
    if !api.zones.values().any(|id| *id == zone) {
        return answer(false, Value::Null, StatusCode::NOT_FOUND, "no such zone");
    }
    if method == axum::http::Method::GET {
        let name = q.get("name").cloned().unwrap_or_default();
        let found: Vec<Value> = api
            .records
            .iter()
            .filter(|(_, (n, _, _))| *n == name)
            .map(|(id, (n, c, comment))| {
                json!({"id": id, "type": "TXT", "name": n, "content": c, "comment": comment})
            })
            .collect();
        return answer(true, json!(found), StatusCode::OK, "");
    }
    let body = body.map(|b| b.0).unwrap_or(Value::Null);
    assert_eq!(body["type"], "TXT", "only TXT records: {body}");
    assert_eq!(body["ttl"], 60);
    api.next_id += 1;
    let id = format!("rec{}", api.next_id);
    let name = body["name"].as_str().unwrap().to_string();
    let content = body["content"].as_str().unwrap().to_string();
    let comment = body["comment"].as_str().unwrap_or("").to_string();
    api.records.insert(id.clone(), (name, content, comment));
    answer(true, json!({"id": id}), StatusCode::OK, "")
}

async fn remove(
    State(api): State<Shared>,
    Path((zone, id)): Path<(String, String)>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    let mut api = api.lock().unwrap();
    if let Some(refused) = gate(
        &mut api,
        &headers,
        format!("DELETE /zones/{zone}/dns_records/{id}"),
    ) {
        return refused;
    }
    match api.records.remove(&id) {
        Some(_) => answer(true, json!({"id": id}), StatusCode::OK, ""),
        None => answer(
            false,
            Value::Null,
            StatusCode::NOT_FOUND,
            "Record not found",
        ),
    }
}

/// Starts the double: its base URL (`/client/v4` style) and its state.
pub async fn start(token: &str, zones: &[(&str, &str)]) -> (String, Shared) {
    let api: Shared = Arc::new(Mutex::new(Api {
        zones: zones
            .iter()
            .map(|(n, id)| (n.to_string(), id.to_string()))
            .collect(),
        records: BTreeMap::new(),
        calls: Vec::new(),
        token: token.to_string(),
        fail: None,
        next_id: 0,
    }));
    let app = Router::new()
        .route("/client/v4/zones", get(zones_route))
        .route(
            "/client/v4/zones/{zone}/dns_records",
            get(list_or_add).post(list_or_add),
        )
        .route("/client/v4/zones/{zone}/dns_records/{id}", delete(remove))
        .with_state(Arc::clone(&api));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/client/v4"), api)
}
