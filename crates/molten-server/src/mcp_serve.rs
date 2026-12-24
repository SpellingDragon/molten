//! Standalone standard HTTP/HTTPS MCP server (`molten mcp-serve`) with
//! unified SSH public-key authentication for non-local access.

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use molten_core::ssh_auth::SshAuthVerifier;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::auth::{MaybePeerIp, auth_router, authorize_request, request_is_non_local};

const MAX_MCP_SERVE_BODY_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct McpServeToolResult {
    pub content: Vec<Value>,
    pub is_error: bool,
}

pub trait McpServeBackend: Send + Sync {
    fn list_tools(&self) -> Pin<Box<dyn Future<Output = Result<Vec<Value>, String>> + Send + '_>>;

    fn call_tool(
        &self,
        name: String,
        arguments: Value,
    ) -> Pin<Box<dyn Future<Output = McpServeToolResult> + Send + '_>>;
}

pub struct McpServeState {
    pub path: String,
    pub static_key: String,
    pub allow_open_loopback: bool,
    pub ssh_auth: Arc<SshAuthVerifier>,
    pub backend: Arc<dyn McpServeBackend>,
}

pub fn normalize_mcp_serve_path(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "/" {
        return "/mcp".to_string();
    }
    if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

pub fn mcp_serve_router(state: Arc<McpServeState>) -> Router {
    let path = normalize_mcp_serve_path(&state.path);
    let verifier = Arc::clone(&state.ssh_auth);
    Router::new()
        .route("/health", get(handle_health))
        .route(&path, post(handle_mcp_rpc))
        .with_state(state)
        .merge(auth_router(verifier))
}

pub async fn run_mcp_serve(
    host: &str,
    port: u16,
    state: Arc<McpServeState>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<SocketAddr, String> {
    let listener = TcpListener::bind(format!("{host}:{port}"))
        .await
        .map_err(|err| format!("failed to bind mcp-serve on {host}:{port}: {err}"))?;
    let local_addr = listener
        .local_addr()
        .map_err(|err| format!("mcp-serve local_addr error: {err}"))?;
    let path = normalize_mcp_serve_path(&state.path);
    let enforce_ssh = state.ssh_auth.enforce_ssh_always();
    let key_count = state.ssh_auth.list_authorized_keys().len();
    eprintln!(
        "molten mcp-serve listening on http://{local_addr}{path} (ssh_auth_required={}, authorized_keys={key_count})",
        if enforce_ssh { "always" } else { "non-local" }
    );
    if enforce_ssh && key_count == 0 {
        eprintln!(
            "warning: non-local SSH auth is required, but no authorized SSH keys found in {} (register keys with `molten auth add-key <pubkey>`)",
            state.ssh_auth.authorized_keys_path().display()
        );
    }
    let router = mcp_serve_router(state);
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown)
    .await
    .map_err(|err| format!("mcp-serve failed: {err}"))?;
    Ok(local_addr)
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let bytes = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("content-length", bytes.len())
        .body(Body::from(bytes))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn jsonrpc_result(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn jsonrpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message },
    })
}

async fn handle_health(State(state): State<Arc<McpServeState>>) -> Response {
    json_response(
        StatusCode::OK,
        json!({
            "ok": true,
            "mode": "mcp-serve",
            "path": normalize_mcp_serve_path(&state.path),
            "enforceSshAlways": state.ssh_auth.enforce_ssh_always(),
            "sshRequiredForNonLocal": true,
            "authorizedKeys": state.ssh_auth.list_authorized_keys().len(),
        }),
    )
}

async fn handle_mcp_rpc(
    State(state): State<Arc<McpServeState>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let non_local = request_is_non_local(&headers, peer_ip);
    let open_local_ok =
        state.allow_open_loopback && !state.ssh_auth.enforce_ssh_always() && !non_local;
    if !open_local_ok {
        let decision = authorize_request(
            Some(state.ssh_auth.as_ref()),
            &state.static_key,
            &headers,
            peer_ip,
        );
        if !decision.is_ok() {
            return json_response(
                StatusCode::UNAUTHORIZED,
                json!({ "error": decision.denial_reason() }),
            );
        }
    }

    let bytes = match to_bytes(body, MAX_MCP_SERVE_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                json!({ "error": "request body too large" }),
            );
        }
    };
    let request: Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                jsonrpc_error(Value::Null, -32700, "parse error"),
            );
        }
    };
    let Some(object) = request.as_object() else {
        return json_response(
            StatusCode::BAD_REQUEST,
            jsonrpc_error(Value::Null, -32600, "invalid request"),
        );
    };
    let id = object.get("id").cloned();
    let Some(method) = object.get("method").and_then(Value::as_str) else {
        return json_response(
            StatusCode::BAD_REQUEST,
            jsonrpc_error(
                id.unwrap_or(Value::Null),
                -32600,
                "invalid request: missing method",
            ),
        );
    };
    if id.is_none() || method.starts_with("notifications/") {
        return Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(Body::empty())
            .unwrap_or_else(|_| Response::new(Body::empty()));
    }
    let id = id.unwrap_or(Value::Null);
    let params = object.get("params").cloned().unwrap_or(Value::Null);
    let response = match method {
        "initialize" => {
            let version = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("2024-11-05");
            jsonrpc_result(
                id,
                json!({
                    "protocolVersion": version,
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "molten-mcp-serve",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                }),
            )
        }
        "ping" => jsonrpc_result(id, json!({})),
        "tools/list" => match state.backend.list_tools().await {
            Ok(tools) => jsonrpc_result(id, json!({ "tools": tools })),
            Err(err) => jsonrpc_error(id, -32603, &err),
        },
        "tools/call" => {
            let Some(name) = params
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return json_response(
                    StatusCode::OK,
                    jsonrpc_error(id, -32602, "missing params.name"),
                );
            };
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let outcome = state.backend.call_tool(name.to_string(), arguments).await;
            jsonrpc_result(
                id,
                json!({
                    "content": outcome.content,
                    "isError": outcome.is_error,
                }),
            )
        }
        _ => jsonrpc_error(id, -32601, "method not found"),
    };
    json_response(StatusCode::OK, response)
}
