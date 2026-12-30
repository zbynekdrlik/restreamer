//! A streamer that a test plays itself (#488): its API v1 as far as
//! restreamer uses it. The real one is another application on the network.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Json, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{any, post};
use serde_json::{Value, json};
use tokio::sync::mpsc;

pub(crate) const BOUND: Duration = Duration::from_secs(10);

/// One WebSocket connection. Dropping it hangs up. Once it has said the whole
/// state it says every second that it is alive, like the real one.
pub(crate) struct Connection {
    pub say: mpsc::UnboundedSender<Value>,
    said: mpsc::UnboundedReceiver<Value>,
    silent: Arc<AtomicBool>,
}

impl Connection {
    /// The client's next message; `None` when it hung up.
    pub async fn hear(&mut self) -> Option<Value> {
        tokio::time::timeout(BOUND, self.said.recv())
            .await
            .expect("the client says something")
    }

    /// Whether the client hangs up long before it would do so for silence.
    pub async fn is_hung_up(&mut self) -> bool {
        let soon = Duration::from_millis(1_500);
        matches!(tokio::time::timeout(soon, self.said.recv()).await, Ok(None))
    }

    /// Stay connected, but say nothing any more.
    pub fn fall_silent(&self) {
        self.silent.store(true, Ordering::Relaxed);
    }
}

#[derive(Clone)]
struct Inner {
    connections: mpsc::UnboundedSender<Connection>,
    commands: Arc<Mutex<Vec<(String, Value)>>>,
    answer: Arc<Mutex<(StatusCode, Value)>>,
}

pub(crate) struct MockStreamer {
    pub url: String,
    connections: mpsc::UnboundedReceiver<Connection>,
    inner: Inner,
}

impl MockStreamer {
    pub async fn start() -> Self {
        let (tx, connections) = mpsc::unbounded_channel();
        let inner = Inner {
            connections: tx,
            commands: Arc::default(),
            answer: Arc::new(Mutex::new((
                StatusCode::OK,
                json!({ "ok": true, "rev": 8 }),
            ))),
        };
        let app = axum::Router::new()
            .route("/api/v1/ws", any(upgrade))
            .route("/api/v1/broadcast", post(command))
            .with_state(inner.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            url,
            connections,
            inner,
        }
    }

    /// The next connection, after its `hello`.
    pub async fn accept(&mut self) -> Connection {
        let mut c = tokio::time::timeout(BOUND, self.connections.recv())
            .await
            .expect("the client connects")
            .unwrap();
        let hello = json!({ "type": "hello", "client": "restreamer" });
        assert_eq!(c.hear().await, Some(hello));
        c
    }

    /// Whether nobody connects for a while.
    pub async fn is_left_alone(&mut self) -> bool {
        let a_while = Duration::from_millis(1_500);
        tokio::time::timeout(a_while, self.connections.recv())
            .await
            .is_err()
    }

    /// Answer every command from now on with a refusal.
    pub fn refuse(&self, status: StatusCode, code: &str, message: &str) {
        let body = json!({ "ok": false, "error": { "code": code, "message": message } });
        *self.inner.answer.lock().unwrap() = (status, body);
    }

    /// The commands so far: who asked, and for what.
    pub fn commands(&self) -> Vec<(String, Value)> {
        self.inner.commands.lock().unwrap().clone()
    }
}

/// The whole state with this broadcast in it.
pub(crate) fn whole(rev: u64, broadcast: Value) -> Value {
    json!({ "type": "state", "state": {
        "api": 1, "version": "0.3.0", "rev": rev, "atMs": 0, "program": "pro", "preview": "post",
        "broadcast": broadcast, "recording": { "on": false, "state": "off" }, "alerts": [],
    } })
}

pub(crate) fn live() -> Value {
    json!({ "on": true, "by": "companion", "sinceMs": 1, "state": "live" })
}

async fn upgrade(State(inner): State<Inner>, ws: WebSocketUpgrade) -> axum::response::Response {
    ws.on_upgrade(move |socket| hold(socket, inner))
}

async fn hold(mut socket: WebSocket, inner: Inner) {
    let (say, mut to_say) = mpsc::unbounded_channel();
    let (heard, said) = mpsc::unbounded_channel();
    let silent = Arc::new(AtomicBool::new(false));
    let connection = Connection {
        say,
        said,
        silent: Arc::clone(&silent),
    };
    if inner.connections.send(connection).is_err() {
        return;
    }
    let mut rev = None;
    let mut second = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            out = to_say.recv() => {
                let Some(out) = out else { return };
                let new = out["rev"].as_u64().or_else(|| out["state"]["rev"].as_u64());
                rev = new.or(rev);
                if socket.send(Message::Text(out.to_string().into())).await.is_err() {
                    return;
                }
            }
            _ = second.tick(), if !silent.load(Ordering::Relaxed) => {
                let Some(rev) = rev else { continue };
                let alive = json!({ "type": "alive", "rev": rev }).to_string();
                if socket.send(Message::Text(alive.into())).await.is_err() {
                    return;
                }
            }
            msg = socket.recv() => match msg {
                Some(Ok(Message::Text(text))) => {
                    let _ = heard.send(serde_json::from_str(&text).unwrap());
                }
                Some(Ok(_)) => {}
                _ => return,
            }
        }
    }
}

async fn command(
    State(inner): State<Inner>,
    headers: HeaderMap,
    Json(args): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let by = headers["x-client"].to_str().unwrap().to_string();
    inner.commands.lock().unwrap().push((by, args));
    let (status, body) = inner.answer.lock().unwrap().clone();
    (status, Json(body))
}
