use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, Notify, oneshot};

#[derive(Clone)]
struct RelistOutcome {
    ok: bool,
    fp: String,
}

struct InFlightEntry {
    abort_tx: oneshot::Sender<()>,
    conversation_id: Option<String>,
    root_conversation_id: Option<String>,
}

struct StdioState {
    bridge_url: String,
    token: String,
    log_path: Option<PathBuf>,
    timeout_ms: u64,
    bound_session_id: Option<String>,
    control_port: u16,
    shutting_down: AtomicBool,
    shutdown_notify: Notify,
    stdout: AsyncMutex<tokio::io::Stdout>,
    relist_waiters: Mutex<Vec<oneshot::Sender<RelistOutcome>>>,
    in_flight: Mutex<HashMap<String, InFlightEntry>>,
    client: reqwest::Client,
}

impl StdioState {
    fn log(&self, val: Value) {
        let Some(path) = &self.log_path else {
            return;
        };
        if let Ok(mut line) = serde_json::to_vec(&val) {
            line.push(b'\n');
            if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
                let _ = f.write_all(&line);
            }
        }
    }

    fn token_matches(&self, got: Option<&str>) -> bool {
        let Some(g) = got else { return false };
        let a = g.as_bytes();
        let b = self.token.as_bytes();
        a.len() == b.len() && bool::from(a.ct_eq(b))
    }

    async fn send_stdout(&self, msg: &Value) {
        let Ok(mut line) = serde_json::to_vec(msg) else {
            return;
        };
        line.push(b'\n');
        let mut out = self.stdout.lock().await;
        let _ = out.write_all(&line).await;
        let _ = out.flush().await;
    }

    fn drain_relist(&self, outcome: RelistOutcome) -> usize {
        let waiters = self
            .relist_waiters
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default();
        let n = waiters.len();
        for tx in waiters {
            let _ = tx.send(outcome.clone());
        }
        n
    }

    fn begin_shutdown(&self, reason: &str) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        let aborted = if let Ok(mut map) = self.in_flight.lock() {
            let count = map.len();
            for (_, entry) in map.drain() {
                let _ = entry.abort_tx.send(());
            }
            count
        } else {
            0
        };
        let drained = self.drain_relist(RelistOutcome {
            ok: false,
            fp: String::new(),
        });
        self.log(json!({
            "dir": "control",
            "method": "shutdown",
            "reason": reason,
            "aborted": aborted,
            "drained": drained,
        }));
        self.shutdown_notify.notify_waiters();
    }

    async fn ask_bridge(&self, payload: Value) -> Result<Value, String> {
        let method = payload
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        self.log(json!({ "dir": "to-bridge", "method": method }));
        let mut req = self
            .client
            .post(&self.bridge_url)
            .header("content-type", "application/json")
            .header("x-bridge-mcp-token", &self.token)
            .json(&payload);
        if self.timeout_ms > 0 {
            req = req.timeout(Duration::from_millis(self.timeout_ms));
        }
        let res = tokio::select! {
            r = req.send() => r.map_err(|e| e.to_string())?,
            _ = self.shutdown_notify.notified() => return Err("mcp server shutdown".to_string()),
        };
        let status = res.status();
        let body: Value = res.json().await.map_err(|e| e.to_string())?;
        if !status.is_success() {
            let err_msg = body
                .get("error")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| format!("bridge answered {}", status.as_u16()));
            return Err(err_msg);
        }
        Ok(body)
    }
}

async fn handle_notify(
    State(st): State<Arc<StdioState>>,
    headers: HeaderMap,
) -> (StatusCode, Value) {
    let tok = headers
        .get("x-bridge-mcp-token")
        .and_then(|v| v.to_str().ok());
    if !st.token_matches(tok) {
        return (StatusCode::FORBIDDEN, json!({ "error": "forbidden" }));
    }
    if st.shutting_down.load(Ordering::Acquire) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "ok": false, "shuttingDown": true }),
        );
    }
    let (tx, rx) = oneshot::channel();
    if let Ok(mut g) = st.relist_waiters.lock() {
        g.push(tx);
    }
    st.send_stdout(&json!({
        "jsonrpc": "2.0",
        "method": "notifications/tools/list_changed",
    }))
    .await;
    st.log(json!({ "dir": "out", "method": "notifications/tools/list_changed" }));

    match rx.await {
        Ok(out) if out.ok => (StatusCode::OK, json!({ "ok": true, "fp": out.fp })),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "ok": false, "shuttingDown": true }),
        ),
    }
}

async fn handle_shutdown(
    State(st): State<Arc<StdioState>>,
    headers: HeaderMap,
) -> (StatusCode, Value) {
    let tok = headers
        .get("x-bridge-mcp-token")
        .and_then(|v| v.to_str().ok());
    if !st.token_matches(tok) {
        return (StatusCode::FORBIDDEN, json!({ "error": "forbidden" }));
    }
    st.begin_shutdown("mcp server shutdown");
    (StatusCode::OK, json!({ "ok": true, "shuttingDown": true }))
}

pub async fn run_mcp_stdio(
    bridge_url: String,
    token: String,
    log_path: Option<PathBuf>,
    timeout_ms: u64,
    bound_session_id: Option<String>,
) -> anyhow::Result<()> {
    if bridge_url.is_empty() || token.is_empty() {
        anyhow::bail!("mcp-stdio: bridge_url and token are required");
    }

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let control_port = listener.local_addr()?.port();

    let st = Arc::new(StdioState {
        bridge_url: bridge_url.clone(),
        token,
        log_path,
        timeout_ms,
        bound_session_id,
        control_port,
        shutting_down: AtomicBool::new(false),
        shutdown_notify: Notify::new(),
        stdout: AsyncMutex::new(tokio::io::stdout()),
        relist_waiters: Mutex::new(Vec::new()),
        in_flight: Mutex::new(HashMap::new()),
        client: reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap_or_else(|_| reqwest::Client::new()),
    });
    st.log(json!({ "dir": "start", "url": bridge_url, "hasToken": true }));

    let app = Router::new()
        .route(
            "/notify",
            post(|s, h| async move {
                let (code, val) = handle_notify(s, h).await;
                (code, axum::Json(val))
            }),
        )
        .route(
            "/shutdown",
            post(|s, h| async move {
                let (code, val) = handle_shutdown(s, h).await;
                (code, axum::Json(val))
            }),
        )
        .with_state(st.clone());

    let st_ctrl = st.clone();
    let ctrl_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                st_ctrl.shutdown_notify.notified().await;
            })
            .await;
    });

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        let line_opt = tokio::select! {
            res = lines.next_line() => res.unwrap_or(None),
            _ = st.shutdown_notify.notified() => None,
        };
        let Some(line) = line_opt else {
            st.begin_shutdown("mcp stdin closed");
            break;
        };
        if st.shutting_down.load(Ordering::Acquire) {
            break;
        }
        let Ok(msg) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let st_msg = st.clone();
        tokio::spawn(async move {
            handle_jsonrpc_message(st_msg, msg).await;
        });
    }

    let _ = tokio::time::timeout(Duration::from_millis(250), ctrl_task).await;
    Ok(())
}

async fn handle_jsonrpc_message(st: Arc<StdioState>, msg: Value) {
    if st.shutting_down.load(Ordering::Acquire) {
        return;
    }
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let id = msg.get("id").cloned();
    let params = msg.get("params");
    st.log(json!({
        "dir": "in",
        "method": method,
        "id": id,
    }));

    match method {
        "initialize" => {
            if let Some(req_id) = id {
                let pv = params
                    .and_then(|p| p.get("protocolVersion"))
                    .and_then(Value::as_str)
                    .unwrap_or("2025-11-25");
                st.send_stdout(&json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": pv,
                        "capabilities": { "tools": { "listChanged": true } },
                        "serverInfo": { "name": "local_mcp", "version": "1.0.0" }
                    }
                }))
                .await;
            }
        }
        "ping" => {
            if let Some(req_id) = id {
                st.send_stdout(&json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {}
                }))
                .await;
            }
        }
        "notifications/initialized" | "notifications/roots/list_changed" => {}
        "notifications/cancelled" => {
            if let Some(req_id_val) = params.and_then(|p| p.get("requestId"))
                && !req_id_val.is_null()
            {
                let req_key = req_id_val
                    .as_str()
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| req_id_val.to_string());
                let entry_opt = st
                    .in_flight
                    .lock()
                    .ok()
                    .and_then(|mut m| m.remove(&req_key));
                if let Some(entry) = entry_opt {
                    let _ = entry.abort_tx.send(());
                    let reason = params
                        .and_then(|p| p.get("reason"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let mut payload = json!({
                        "method": "tools/cancel",
                        "requestId": req_key,
                        "reason": reason,
                    });
                    if let Some(cid) = entry.conversation_id {
                        payload["conversationId"] = json!(cid);
                    }
                    if let Some(rcid) = entry.root_conversation_id {
                        payload["rootConversationId"] = json!(rcid);
                    }
                    let _ = st.ask_bridge(payload).await;
                }
            }
        }
        "tools/list" => {
            let callback = format!("http://127.0.0.1:{}/notify", st.control_port);
            match st
                .ask_bridge(json!({ "method": "tools/list", "callback": callback }))
                .await
            {
                Ok(result) => {
                    if st.shutting_down.load(Ordering::Acquire) {
                        return;
                    }
                    let tools = result.get("tools").cloned().unwrap_or_else(|| json!([]));
                    let fp = result
                        .get("fp")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    if let Some(req_id) = id {
                        st.send_stdout(&json!({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": { "tools": tools }
                        }))
                        .await;
                    }
                    st.drain_relist(RelistOutcome { ok: true, fp });
                }
                Err(err) => {
                    if !st.shutting_down.load(Ordering::Acquire)
                        && let Some(req_id) = id
                    {
                        st.send_stdout(&json!({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": { "code": -32000, "message": err }
                        }))
                        .await;
                    }
                }
            }
        }
        "tools/call" => {
            let key = id.as_ref().map(|v| {
                v.as_str()
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| v.to_string())
            });
            let meta = params
                .and_then(|p| p.get("_meta"))
                .and_then(Value::as_object);
            let conversation_id = meta
                .and_then(|m| m.get("antigravity.google/conversation_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .or_else(|| st.bound_session_id.clone());
            let root_conversation_id = meta
                .and_then(|m| m.get("antigravity.google/root_conversation_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);

            let (abort_tx, abort_rx) = oneshot::channel();
            if let Some(k) = &key
                && let Ok(mut map) = st.in_flight.lock()
            {
                map.insert(
                    k.clone(),
                    InFlightEntry {
                        abort_tx,
                        conversation_id: conversation_id.clone(),
                        root_conversation_id: root_conversation_id.clone(),
                    },
                );
            }

            let name = params
                .and_then(|p| p.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let arguments = params
                .and_then(|p| p.get("arguments"))
                .cloned()
                .unwrap_or_else(|| json!({}));
            let mut payload = json!({
                "method": "tools/call",
                "requestId": key,
                "name": name,
                "arguments": arguments,
            });
            if let Some(cid) = conversation_id {
                payload["conversationId"] = json!(cid);
            }
            if let Some(rcid) = root_conversation_id {
                payload["rootConversationId"] = json!(rcid);
            }

            let outcome = tokio::select! {
                r = st.ask_bridge(payload) => Some(r),
                _ = abort_rx => None,
            };

            if let Some(k) = &key
                && let Ok(mut map) = st.in_flight.lock()
            {
                map.remove(k);
            }

            let Some(res) = outcome else {
                return;
            };
            if st.shutting_down.load(Ordering::Acquire) {
                return;
            }
            let Some(req_id) = id else { return };
            match res {
                Ok(val) => {
                    let content = val.get("content").cloned().unwrap_or_else(|| json!([]));
                    let is_err = val.get("isError").and_then(Value::as_bool) == Some(true);
                    st.send_stdout(&json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": content,
                            "isError": is_err,
                        }
                    }))
                    .await;
                }
                Err(err) => {
                    st.send_stdout(&json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{ "type": "text", "text": err }],
                            "isError": true,
                        }
                    }))
                    .await;
                }
            }
        }
        _ => {
            if let Some(req_id) = id {
                st.send_stdout(&json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32601,
                        "message": format!("harness mcp: unknown method {method}"),
                    }
                }))
                .await;
            }
        }
    }
}
