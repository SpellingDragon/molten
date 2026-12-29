//! Distributed fabric HTTP gateway: execution-plane worker registration and
//! long-poll dispatch, reasoning-worker registration and task dispatch, direct
//! peer reasoning RPC with companion MCP callback bridge, and cross-node MCP
//! relay endpoints.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{ConnectInfo, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use molten_core::config::FeaturesConfig;
use molten_core::history::{CLIENT_SESSION_HEADERS, text_fp};
use molten_core::planes::{
    is_subagent_orchestration_tool, is_valid_plane_id, parse_mcp_tool_namespace,
};
use molten_core::session::{BranchBook, MOLTEN_SESSION_HEADER, SessionSelectorError};
use molten_core::ssh_auth::SshAuthVerifier;
use molten_core::translate::ModelEntry;
use molten_core::vault::SessionVaultStore;
use molten_drivers::ReasoningDriver;
use molten_drivers::peer::{
    ReasoningFabricRegistry, ReasoningRpcRequest, ReasoningRpcResult, execute_local_driver_rpc,
};
use molten_mcp::fabric::{ExecutionFabricRegistry, FabricToolOutcome};
use molten_mcp::interceptor::InterceptorChain;
use molten_mcp::pool::McpPoolManager;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::auth::{MaybePeerIp, authorize_request, request_is_non_local};

const MAX_FABRIC_BODY_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_WORKER_WAIT_MS: u64 = 15_000;
const MAX_WORKER_WAIT_MS: u64 = 25_000;
const MAX_REMOTE_MCP_WAIT_MS: u64 = 10_000;
const LOCAL_RELAY_PATH: &str = "/local/mcp";
const MCP_BRIDGE_TOKEN_HEADER: &str = "x-bridge-mcp-token";
const MCP_BRIDGE_ALT_TOKEN_HEADER: &str = "x-molten-mcp-token";
const LEGACY_MOLTEN_SESSION_HEADER: &str = "x-molten-session";
const MOLTEN_CLIENT_SCOPE_HEADER: &str = "x-molten-client-scope";
const MOLTEN_SUBAGENT_SESSION_HEADER: &str = "x-molten-subagent-session";
const MAX_EVENT_PREVIEW_CHARS: usize = 512;
const MAX_EVENT_SUMMARY_CHARS: usize = 240;

pub struct FabricApiState {
    pub key: String,
    pub ssh_auth: Option<Arc<SshAuthVerifier>>,
    pub features: FeaturesConfig,
    pub execution_fabric: Arc<ExecutionFabricRegistry>,
    pub reasoning_fabric: Arc<ReasoningFabricRegistry>,
    pub mcp_pool: Option<Arc<McpPoolManager>>,
    pub local_driver: Option<Arc<dyn ReasoningDriver>>,
    pub local_exe_path: Option<PathBuf>,
    pub state_dir: PathBuf,
}

struct FabricRouterState {
    api: Arc<FabricApiState>,
    relay: Arc<LocalRelay>,
}

struct LocalRelay {
    api: Arc<FabricApiState>,
    active_rpc_ids: Arc<Mutex<Vec<String>>>,
    base_url: OnceCell<String>,
}

impl LocalRelay {
    fn new(api: Arc<FabricApiState>) -> Self {
        Self {
            api,
            active_rpc_ids: Arc::new(Mutex::new(Vec::new())),
            base_url: OnceCell::new(),
        }
    }

    async fn ensure_started(self: &Arc<Self>) -> Result<String, String> {
        let this = Arc::clone(self);
        let url = self
            .base_url
            .get_or_try_init(|| async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .map_err(|err| format!("failed to bind local reasoning relay: {err}"))?;
                let addr = listener
                    .local_addr()
                    .map_err(|err| format!("local reasoning relay address error: {err}"))?;
                let router = Router::new()
                    .route(LOCAL_RELAY_PATH, post(handle_local_relay))
                    .with_state(Arc::clone(&this));
                tokio::spawn(async move {
                    let _ = axum::serve(listener, router).await;
                });
                Ok::<String, String>(format!(
                    "http://127.0.0.1:{}{}",
                    addr.port(),
                    LOCAL_RELAY_PATH
                ))
            })
            .await?;
        Ok(url.clone())
    }

    fn push_active_rpc(self: &Arc<Self>, rpc_id: &str) -> ActiveRpcGuard {
        if let Ok(mut ids) = self.active_rpc_ids.lock() {
            ids.push(rpc_id.to_string());
        }
        ActiveRpcGuard {
            active_rpc_ids: Arc::clone(&self.active_rpc_ids),
            rpc_id: rpc_id.to_string(),
        }
    }

    fn current_rpc_id(&self) -> Option<String> {
        self.active_rpc_ids
            .lock()
            .ok()
            .and_then(|ids| ids.last().cloned())
    }
}

struct ActiveRpcGuard {
    active_rpc_ids: Arc<Mutex<Vec<String>>>,
    rpc_id: String,
}

impl Drop for ActiveRpcGuard {
    fn drop(&mut self) {
        if let Ok(mut ids) = self.active_rpc_ids.lock()
            && let Some(pos) = ids.iter().rposition(|id| id == &self.rpc_id)
        {
            ids.remove(pos);
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlaneRegisterRequest {
    #[serde(alias = "plane_id")]
    plane_id: String,
    #[serde(alias = "worker_id")]
    worker_id: String,
    #[serde(default)]
    tools: Vec<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlaneUnregisterRequest {
    #[serde(alias = "plane_id")]
    plane_id: String,
    #[serde(alias = "worker_id")]
    worker_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlanePollRequest {
    #[serde(alias = "plane_id")]
    plane_id: String,
    #[serde(alias = "worker_id")]
    worker_id: String,
    #[serde(default, alias = "wait_ms")]
    wait_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlaneResultRequest {
    #[serde(alias = "call_id")]
    call_id: String,
    #[serde(alias = "worker_id")]
    worker_id: String,
    #[serde(default)]
    content: Option<Vec<Value>>,
    #[serde(default, alias = "is_error")]
    is_error: Option<bool>,
    #[serde(default)]
    outcome: Option<FabricToolOutcome>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReasoningRegisterRequest {
    #[serde(alias = "slot_id")]
    slot_id: String,
    #[serde(alias = "worker_id")]
    worker_id: String,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    models: Vec<ModelEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReasoningUnregisterRequest {
    #[serde(alias = "slot_id")]
    slot_id: String,
    #[serde(alias = "worker_id")]
    worker_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReasoningPollRequest {
    #[serde(alias = "slot_id")]
    slot_id: String,
    #[serde(alias = "worker_id")]
    worker_id: String,
    #[serde(default, alias = "wait_ms")]
    wait_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReasoningRespondRequest {
    #[serde(alias = "task_id")]
    task_id: String,
    #[serde(alias = "worker_id")]
    worker_id: String,
    result: ReasoningRpcResult,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RemoteMcpReplyRequest {
    #[serde(alias = "call_id")]
    call_id: String,
    #[serde(default)]
    status: Option<u16>,
    #[serde(default)]
    response: Value,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct McpPollQuery {
    #[serde(default, alias = "rpc_id")]
    rpc_id: Option<String>,
    #[serde(default, alias = "wait_ms")]
    wait_ms: Option<u64>,
}

pub fn fabric_router(state: Arc<FabricApiState>) -> Router {
    let router_state = Arc::new(FabricRouterState {
        relay: Arc::new(LocalRelay::new(Arc::clone(&state))),
        api: state,
    });
    Router::new()
        .route("/v1/fabric/planes/register", post(handle_plane_register))
        .route(
            "/v1/fabric/planes/unregister",
            post(handle_plane_unregister),
        )
        .route("/v1/fabric/planes/poll", post(handle_plane_poll))
        .route("/v1/fabric/planes/result", post(handle_plane_result))
        .route(
            "/v1/fabric/reasoning/register",
            post(handle_reasoning_register),
        )
        .route(
            "/v1/fabric/reasoning/unregister",
            post(handle_reasoning_unregister),
        )
        .route("/v1/fabric/reasoning/poll", post(handle_reasoning_poll))
        .route(
            "/v1/fabric/reasoning/respond",
            post(handle_reasoning_respond),
        )
        .route(
            "/v1/fabric/reasoning/mcp-bridge",
            post(handle_reasoning_mcp_bridge),
        )
        .route("/v1/fabric/reasoning/rpc", post(handle_reasoning_rpc))
        .route(
            "/v1/fabric/reasoning/mcp-poll",
            get(handle_reasoning_mcp_poll),
        )
        .route(
            "/v1/fabric/reasoning/mcp-reply",
            post(handle_reasoning_mcp_reply),
        )
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&router_state),
            fabric_gate_and_auth,
        ))
        .with_state(router_state)
}

async fn fabric_gate_and_auth(
    State(state): State<Arc<FabricRouterState>>,
    request: Request,
    next: Next,
) -> Response {
    if !state.api.features.distributed_fabric {
        return json_response(
            StatusCode::NOT_FOUND,
            json!({
                "error": "distributed_fabric_disabled",
                "message": "distributed fabric is disabled: enable features.distributed_fabric",
            }),
        );
    }
    let peer_ip = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip());
    let decision = authorize_request(
        state.api.ssh_auth.as_deref(),
        &state.api.key,
        request.headers(),
        peer_ip,
    );
    if !decision.is_ok() {
        return json_response(
            StatusCode::UNAUTHORIZED,
            json!({ "error": decision.denial_reason() }),
        );
    }
    next.run(request).await
}

struct PlaneMcpState {
    api: Arc<FabricApiState>,
    vault: Option<Arc<SessionVaultStore>>,
    book: Option<Arc<BranchBook>>,
    scope_create_lock: Mutex<()>,
}

pub fn plane_mcp_router(
    state: Arc<FabricApiState>,
    vault: Option<Arc<SessionVaultStore>>,
) -> Router {
    plane_mcp_router_with_book(state, vault, None)
}

pub fn plane_mcp_router_with_book(
    state: Arc<FabricApiState>,
    vault: Option<Arc<SessionVaultStore>>,
    book: Option<Arc<BranchBook>>,
) -> Router {
    let plane_state = Arc::new(PlaneMcpState {
        api: state,
        vault,
        book,
        scope_create_lock: Mutex::new(()),
    });
    Router::new()
        .route(
            "/v1/planes/:plane_id/mcp",
            post(handle_plane_mcp).get(handle_plane_mcp_get),
        )
        .with_state(plane_state)
}

fn resolve_plane_book(state: &PlaneMcpState) -> Option<Arc<BranchBook>> {
    if let Some(book) = &state.book {
        return Some(Arc::clone(book));
    }
    if state.api.state_dir.as_os_str().is_empty() {
        return None;
    }
    Some(Arc::new(BranchBook::new(&state.api.state_dir)))
}

fn header_non_empty(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn extract_header_client_scope(headers: &HeaderMap) -> Option<String> {
    header_non_empty(headers, MOLTEN_CLIENT_SCOPE_HEADER).or_else(|| {
        CLIENT_SESSION_HEADERS
            .iter()
            .find_map(|name| header_non_empty(headers, name))
    })
}

fn extract_meta_session_id(params: &Value) -> Option<String> {
    params
        .get("_meta")
        .and_then(|meta| meta.get("sessionId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

#[derive(Debug, PartialEq, Eq)]
enum SessionSelector {
    Explicit(String),
    UnboundClientScope(String),
    None,
}

fn lookup_bound_client_scope(book: &BranchBook, scope: &str) -> Option<String> {
    if let Some(grafted) = book.grafted_session_for_scope(scope) {
        return Some(grafted.session_id);
    }
    let fp = text_fp(scope);
    for candidate in [fp.as_str(), scope] {
        if let Some(found) = book.session_id_for_client(candidate) {
            return Some(found);
        }
    }
    None
}

fn extract_session_selector_with_book(
    headers: &HeaderMap,
    params: &Value,
    book: Option<&BranchBook>,
) -> SessionSelector {
    if let Some(sid) = header_non_empty(headers, MOLTEN_SESSION_HEADER)
        .or_else(|| header_non_empty(headers, LEGACY_MOLTEN_SESSION_HEADER))
    {
        return SessionSelector::Explicit(sid);
    }
    let meta_sid = extract_meta_session_id(params);
    if let Some(scope) = extract_header_client_scope(headers) {
        if let Some(book) = book
            && let Some(bound_sid) = lookup_bound_client_scope(book, &scope)
        {
            return SessionSelector::Explicit(bound_sid);
        }
        if let Some(meta_sid) = meta_sid {
            return SessionSelector::Explicit(meta_sid);
        }
        return SessionSelector::UnboundClientScope(scope);
    }
    match meta_sid {
        Some(sid) => SessionSelector::Explicit(sid),
        None => SessionSelector::None,
    }
}

fn ensure_isolated_client_scope_session(
    state: &PlaneMcpState,
    book: &BranchBook,
    scope: &str,
    opening_hint: &str,
) -> Result<String, String> {
    let _guard = state
        .scope_create_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(reused) = lookup_bound_client_scope(book, scope) {
        return Ok(reused);
    }
    // Keep client_scope and session_id in separate namespaces so a scope matching
    // "latest" or an existing session id/prefix never binds to another session.
    let known: BTreeSet<String> = book
        .all()
        .into_iter()
        .map(|branch| branch.session_id.trim().to_string())
        .filter(|sid| !sid.is_empty())
        .collect();
    let new_sid = loop {
        let candidate = uuid::Uuid::new_v4().to_string();
        if !known.contains(&candidate)
            && matches!(
                book.resolve_session_selector(&candidate),
                Err(SessionSelectorError::NotFound(_))
            )
        {
            break candidate;
        }
    };
    let created = book.ensure_external_session(Some(&new_sid), opening_hint);
    if created != new_sid {
        return Err(format!(
            "persist_failed: failed to allocate isolated session for client_scope '{scope}'"
        ));
    }
    if let Err(err) = book.bind_client_scope_to_session(scope, &created) {
        return Err(format!(
            "scope_bind_failed: failed to bind client_scope '{scope}' to new session '{created}': {err}"
        ));
    }
    let graft_persisted = book
        .grafted_session_for_scope(scope)
        .is_some_and(|branch| branch.session_id == created);
    if !graft_persisted {
        return Err(format!(
            "persist_failed: failed to persist client_scope '{scope}' graft for new session '{created}'"
        ));
    }
    Ok(created)
}

fn persist_failed_tool_result(
    plane_id: &str,
    session_id: &str,
    tool_name: &str,
    subagent_session_id: Option<&str>,
    original_is_error: bool,
    original_result: Value,
) -> Value {
    let mut content = vec![json!({
        "type": "text",
        "text": format!(
            "persist_failed: tool '{tool_name}' ALREADY EXECUTED on plane '{plane_id}' for session '{session_id}' (original isError={original_is_error}), but failed to persist PlaneToolExecution ledger event (seq=0). DO NOT retry or re-send this tool call."
        ),
    })];
    if let Some(blocks) = original_result.get("content").and_then(Value::as_array) {
        content.extend(blocks.iter().cloned());
    }
    let mut structured = json!({
        "error": "persist_failed",
        "executed": true,
        "retryable": false,
        "toolExecuted": true,
        "doNotRetry": true,
        "planeId": plane_id,
        "toolName": tool_name,
        "sessionId": session_id,
        "originalIsError": original_is_error,
        "seq": 0,
    });
    if let Some(sub_sid) = subagent_session_id
        && let Some(obj) = structured.as_object_mut()
    {
        obj.insert(
            "subagentSessionId".to_string(),
            Value::String(sub_sid.to_string()),
        );
    }
    json!({
        "content": content,
        "structuredContent": structured,
        "isError": true,
    })
}

fn is_filtered_plane_tool(name: &str) -> bool {
    if is_subagent_orchestration_tool(name) {
        return true;
    }
    let canonical = name.strip_prefix("mcp__local_mcp__").unwrap_or(name);
    if is_subagent_orchestration_tool(canonical) {
        return true;
    }
    parse_mcp_tool_namespace(name).is_some_and(|(_, tool)| is_subagent_orchestration_tool(tool))
}

fn filter_plane_tools(tools: Vec<Value>) -> Vec<Value> {
    tools
        .into_iter()
        .filter(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .is_none_or(|name| !is_filtered_plane_tool(name))
        })
        .collect()
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    if max_chars <= 3 {
        return text.chars().take(max_chars).collect();
    }
    let mut out: String = text.chars().take(max_chars - 3).collect();
    out.push_str("...");
    out
}

fn extract_result_preview_text(result: &Value) -> String {
    let Some(blocks) = result.get("content").and_then(Value::as_array) else {
        return String::new();
    };
    let mut parts = Vec::new();
    for block in blocks {
        if block.get("type").and_then(Value::as_str) == Some("text")
            && let Some(text) = block.get("text").and_then(Value::as_str)
        {
            parts.push(text.to_string());
        } else if let Ok(raw) = serde_json::to_string(block) {
            parts.push(raw);
        }
    }
    parts.join("\n")
}

async fn handle_plane_mcp_get() -> Response {
    Response::builder()
        .status(StatusCode::METHOD_NOT_ALLOWED)
        .header("allow", "POST")
        .body(Body::empty())
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn jsonrpc_result(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn jsonrpc_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message.into() },
    })
}

/// Resolve the newest persisted session so a static `plane-mcp` mount without an
/// explicit session header can still rehydrate handles minted under the active session.
fn latest_vault_session(state: &PlaneMcpState) -> Option<String> {
    let branch = resolve_plane_book(state)?
        .resolve_session_selector("latest")
        .ok()?;
    let session_id = branch.session_id.trim();
    if session_id.is_empty() {
        None
    } else {
        Some(session_id.to_string())
    }
}

async fn handle_plane_mcp(
    State(state): State<Arc<PlaneMcpState>>,
    Path(plane_id): Path<String>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let non_local = request_is_non_local(&headers, peer_ip);
    let open_local = !non_local
        && state
            .api
            .ssh_auth
            .as_deref()
            .is_none_or(|verifier| !verifier.enforce_ssh_always());
    if !open_local {
        let decision = authorize_request(
            state.api.ssh_auth.as_deref(),
            &state.api.key,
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
    let plane = plane_id.trim();
    if !is_valid_plane_id(plane) {
        return json_response(
            StatusCode::BAD_REQUEST,
            jsonrpc_error(
                Value::Null,
                -32602,
                format!("invalid execution plane id: {plane}"),
            ),
        );
    }
    let bytes = match to_bytes(body, MAX_FABRIC_BODY_BYTES).await {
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
                .filter(|value| !value.trim().is_empty())
                .unwrap_or("2024-11-05");
            jsonrpc_result(
                id,
                json!({
                    "protocolVersion": version,
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": format!("molten-plane-{plane}"),
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                }),
            )
        }
        "ping" => jsonrpc_result(id, json!({})),
        "tools/list" => {
            if !state.api.execution_fabric.has_fabric_target(plane) {
                jsonrpc_error(
                    id,
                    -32602,
                    format!("unknown or offline execution plane '{plane}'"),
                )
            } else {
                let fabric = &state.api.execution_fabric;
                if fabric.has_live_worker(plane) {
                    let tools = filter_plane_tools(fabric.plane_tools(plane));
                    if tools.is_empty() {
                        match fabric.refresh_worker_tools(plane).await {
                            Ok(tools) => {
                                let tools = filter_plane_tools(tools);
                                if !tools.is_empty() {
                                    fabric.cache_plane_tools(plane, tools.clone());
                                }
                                jsonrpc_result(id, json!({ "tools": tools }))
                            }
                            Err(err) => jsonrpc_error(id, -32603, err),
                        }
                    } else {
                        jsonrpc_result(id, json!({ "tools": tools }))
                    }
                } else if fabric.endpoint(plane).is_some() && !fabric.has_endpoint_catalog(plane) {
                    match fabric.refresh_endpoint_tools(plane).await {
                        Ok(tools) => {
                            let tools = filter_plane_tools(tools);
                            if !tools.is_empty() {
                                fabric.cache_plane_tools(plane, tools.clone());
                            }
                            jsonrpc_result(id, json!({ "tools": tools }))
                        }
                        Err(err) => jsonrpc_error(id, -32603, err),
                    }
                } else {
                    let tools = filter_plane_tools(fabric.plane_tools(plane));
                    jsonrpc_result(id, json!({ "tools": tools }))
                }
            }
        }
        "tools/call" => {
            let Some(tool_name) = params
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
            else {
                return json_response(
                    StatusCode::OK,
                    jsonrpc_error(id, -32602, "missing params.name"),
                );
            };
            if !state.api.execution_fabric.has_fabric_target(plane) {
                return json_response(
                    StatusCode::OK,
                    jsonrpc_error(
                        id,
                        -32602,
                        format!("unknown or offline execution plane '{plane}'"),
                    ),
                );
            }
            let mut arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let ledger_book = resolve_plane_book(state.as_ref());
            let session_selector =
                extract_session_selector_with_book(&headers, &params, ledger_book.as_deref());
            let subagent_session = header_non_empty(&headers, MOLTEN_SUBAGENT_SESSION_HEADER);
            let opening_hint = format!("{plane}:{tool_name}");
            let ledger_arguments = ledger_book.is_some().then(|| arguments.clone());
            let default_scope = format!("plane:{plane}");
            let vault_store = state
                .vault
                .as_deref()
                .filter(|_| state.api.features.vault_redaction);
            let (explicit_session, mut fixed_session_id, isolated_unbound) = match session_selector
            {
                SessionSelector::Explicit(sid) => (Some(sid), None, false),
                SessionSelector::UnboundClientScope(scope) => {
                    if let Some(book) = ledger_book.as_ref() {
                        match ensure_isolated_client_scope_session(
                            state.as_ref(),
                            book,
                            &scope,
                            &opening_hint,
                        ) {
                            Ok(created) => (Some(created.clone()), Some(created), true),
                            Err(err) => {
                                return json_response(
                                    StatusCode::OK,
                                    jsonrpc_result(
                                        id,
                                        json!({
                                            "content": [{
                                                "type": "text",
                                                "text": err,
                                            }],
                                            "isError": true,
                                        }),
                                    ),
                                );
                            }
                        }
                    } else {
                        (Some(scope), None, true)
                    }
                }
                SessionSelector::None => (None, None, false),
            };
            let latest_session = if explicit_session.is_none() {
                latest_vault_session(state.as_ref())
            } else {
                None
            };
            if let Some(vault_store) = vault_store {
                if let Some(sid) = explicit_session.as_deref() {
                    vault_store.rehydrate_outbound_json(sid, &mut arguments);
                }
                if !isolated_unbound {
                    vault_store.rehydrate_outbound_json(&default_scope, &mut arguments);
                }
                if let Some(latest_sid) = latest_session.as_deref() {
                    vault_store.rehydrate_outbound_json(latest_sid, &mut arguments);
                }
                let check_scope = explicit_session
                    .as_deref()
                    .or(latest_session.as_deref())
                    .unwrap_or(&default_scope);
                if let Err(unresolved) = InterceptorChain::unredact_json_checked(
                    vault_store,
                    check_scope,
                    tool_name,
                    &mut arguments,
                ) {
                    return json_response(
                        StatusCode::OK,
                        jsonrpc_result(
                            id,
                            json!({
                                "content": [{
                                    "type": "text",
                                    "text": InterceptorChain::format_unresolved_vault_handles_error(
                                        tool_name,
                                        &unresolved,
                                    ),
                                }],
                                "isError": true,
                            }),
                        ),
                    );
                }
            }
            if fixed_session_id.is_none()
                && let Some(book) = ledger_book.as_ref()
            {
                let selector = explicit_session.as_deref().or(latest_session.as_deref());
                fixed_session_id = Some(book.ensure_external_session(selector, &opening_hint));
            }
            let active_scope = fixed_session_id
                .as_deref()
                .or(explicit_session.as_deref())
                .unwrap_or(&default_scope);
            let outcome = state
                .api
                .execution_fabric
                .dispatch_tool_call(
                    plane,
                    active_scope,
                    tool_name,
                    arguments,
                    Duration::from_secs(120),
                )
                .await;
            let Some(FabricToolOutcome {
                mut content,
                is_error,
            }) = outcome
            else {
                return json_response(
                    StatusCode::OK,
                    jsonrpc_result(
                        id,
                        json!({
                            "content": [{
                                "type": "text",
                                "text": format!(
                                    "tool '{tool_name}' is not available on execution plane '{plane}'"
                                ),
                            }],
                            "isError": true,
                        }),
                    ),
                );
            };
            if let Some(vault_store) = vault_store {
                for block in content.iter_mut() {
                    let Some(block_object) = block.as_object_mut() else {
                        continue;
                    };
                    if block_object.get("type").and_then(Value::as_str) != Some("text") {
                        continue;
                    }
                    let Some(text) = block_object.get("text").and_then(Value::as_str) else {
                        continue;
                    };
                    let scrubbed = vault_store.scrub_inbound_text(active_scope, tool_name, text);
                    block_object.insert("text".to_string(), Value::String(scrubbed));
                }
            }
            let mut result = json!({ "content": content, "isError": is_error });
            if let (Some(book), Some(resolved_session_id)) = (ledger_book, fixed_session_id) {
                let is_error = result
                    .get("isError")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let ledger_vault = vault_store;
                let args_raw = ledger_arguments
                    .as_ref()
                    .and_then(|value| serde_json::to_string(value).ok())
                    .unwrap_or_default();
                let output_raw = extract_result_preview_text(&result);
                let (redacted_args, redacted_output) = match ledger_vault {
                    Some(vault) => (
                        vault.scrub_inbound_text(&resolved_session_id, tool_name, &args_raw),
                        vault.scrub_inbound_text(&resolved_session_id, tool_name, &output_raw),
                    ),
                    None => (args_raw, output_raw),
                };
                let args_preview = truncate_chars(&redacted_args, MAX_EVENT_PREVIEW_CHARS);
                let output_preview = truncate_chars(&redacted_output, MAX_EVENT_PREVIEW_CHARS);
                let raw_summary = format!(
                    "{plane}:{tool_name} ({}){}",
                    if is_error { "error" } else { "ok" },
                    if output_preview.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", truncate_chars(&output_preview, 160))
                    }
                );
                let summary = match ledger_vault {
                    Some(vault) => {
                        vault.scrub_inbound_text(&resolved_session_id, tool_name, &raw_summary)
                    }
                    None => raw_summary,
                };
                let summary = truncate_chars(&summary, MAX_EVENT_SUMMARY_CHARS);
                let payload = json!({
                    "planeId": plane,
                    "toolName": tool_name,
                    "isError": is_error,
                    "argumentsPreview": args_preview,
                    "outputPreview": output_preview,
                });
                let (_, seq) = book.record_plane_tool_execution(
                    Some(&resolved_session_id),
                    plane,
                    tool_name,
                    &summary,
                    is_error,
                    subagent_session.as_deref(),
                    Some(payload),
                );
                if seq == 0 {
                    result = persist_failed_tool_result(
                        plane,
                        &resolved_session_id,
                        tool_name,
                        subagent_session.as_deref(),
                        is_error,
                        result,
                    );
                }
            }
            jsonrpc_result(id, result)
        }
        _ => jsonrpc_error(id, -32601, "method not found"),
    };
    json_response(StatusCode::OK, response)
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let bytes = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(bytes))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

async fn read_json_value(body: Body) -> Result<Value, String> {
    let bytes = to_bytes(body, MAX_FABRIC_BODY_BYTES)
        .await
        .map_err(|err| format!("request body read failed: {err}"))?;
    serde_json::from_slice::<Value>(&bytes).map_err(|err| format!("invalid JSON body: {err}"))
}

fn plane_error(status: StatusCode, message: String) -> Response {
    json_response(status, json!({ "ok": false, "error": message }))
}

fn strip_callback(body: &mut Value) {
    if let Some(object) = body.as_object_mut() {
        object.remove("callback");
    }
}

fn header_mcp_token(headers: &HeaderMap) -> String {
    headers
        .get(MCP_BRIDGE_TOKEN_HEADER)
        .or_else(|| headers.get(MCP_BRIDGE_ALT_TOKEN_HEADER))
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .unwrap_or("")
        .to_string()
}

fn reasoning_error_json(
    error_kind: &str,
    status: Option<u16>,
    message: String,
    retry_after_ms: Option<u64>,
) -> Value {
    serde_json::to_value(ReasoningRpcResult::Error {
        error_kind: error_kind.to_string(),
        status,
        message,
        retry_after_ms,
    })
    .unwrap_or_else(|_| {
        json!({
            "kind": "error",
            "errorKind": error_kind,
            "message": "failed to encode reasoning error",
        })
    })
}

async fn handle_plane_register(
    State(state): State<Arc<FabricRouterState>>,
    body: Body,
) -> Response {
    let value = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return plane_error(StatusCode::BAD_REQUEST, err),
    };
    let request: PlaneRegisterRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(err) => {
            return plane_error(
                StatusCode::BAD_REQUEST,
                format!("invalid plane register request: {err}"),
            );
        }
    };
    match state.api.execution_fabric.register_worker(
        &request.plane_id,
        &request.worker_id,
        request.tools,
    ) {
        Ok(registration) => {
            if !registration.tools.is_empty() {
                state
                    .api
                    .execution_fabric
                    .cache_plane_tools(&registration.plane_id, registration.tools.clone());
            }
            json_response(
                StatusCode::OK,
                json!({ "ok": true, "registration": registration }),
            )
        }
        Err(err) => plane_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn handle_plane_unregister(
    State(state): State<Arc<FabricRouterState>>,
    body: Body,
) -> Response {
    let value = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return plane_error(StatusCode::BAD_REQUEST, err),
    };
    let request: PlaneUnregisterRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(err) => {
            return plane_error(
                StatusCode::BAD_REQUEST,
                format!("invalid plane unregister request: {err}"),
            );
        }
    };
    let removed = state
        .api
        .execution_fabric
        .unregister_worker(&request.plane_id, &request.worker_id);
    json_response(StatusCode::OK, json!({ "ok": true, "removed": removed }))
}

async fn handle_plane_poll(State(state): State<Arc<FabricRouterState>>, body: Body) -> Response {
    let value = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return plane_error(StatusCode::BAD_REQUEST, err),
    };
    let request: PlanePollRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(err) => {
            return plane_error(
                StatusCode::BAD_REQUEST,
                format!("invalid plane poll request: {err}"),
            );
        }
    };
    let plane_id = request.plane_id.trim();
    if !is_valid_plane_id(plane_id) {
        return plane_error(
            StatusCode::BAD_REQUEST,
            format!("invalid execution plane id: {plane_id}"),
        );
    }
    if request.worker_id.trim().is_empty() {
        return plane_error(
            StatusCode::BAD_REQUEST,
            "worker_id must not be empty".to_string(),
        );
    }
    let wait_ms = request
        .wait_ms
        .unwrap_or(DEFAULT_WORKER_WAIT_MS)
        .min(MAX_WORKER_WAIT_MS);
    match state
        .api
        .execution_fabric
        .poll_next_call(
            plane_id,
            request.worker_id.trim(),
            Duration::from_millis(wait_ms),
        )
        .await
    {
        Ok(call) => json_response(StatusCode::OK, json!({ "ok": true, "call": call })),
        Err(err) => plane_error(StatusCode::NOT_FOUND, err),
    }
}

async fn handle_plane_result(State(state): State<Arc<FabricRouterState>>, body: Body) -> Response {
    let value = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return plane_error(StatusCode::BAD_REQUEST, err),
    };
    let request: PlaneResultRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(err) => {
            return plane_error(
                StatusCode::BAD_REQUEST,
                format!("invalid plane result request: {err}"),
            );
        }
    };
    let outcome = request.outcome.unwrap_or_else(|| FabricToolOutcome {
        content: request.content.unwrap_or_default(),
        is_error: request.is_error.unwrap_or(false),
    });
    match state
        .api
        .execution_fabric
        .complete_call(&request.call_id, &request.worker_id, outcome)
    {
        Ok(()) => json_response(StatusCode::OK, json!({ "ok": true })),
        Err(err) => plane_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn handle_reasoning_register(
    State(state): State<Arc<FabricRouterState>>,
    body: Body,
) -> Response {
    let value = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return plane_error(StatusCode::BAD_REQUEST, err),
    };
    let request: ReasoningRegisterRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(err) => {
            return plane_error(
                StatusCode::BAD_REQUEST,
                format!("invalid reasoning register request: {err}"),
            );
        }
    };
    let kind = request.kind.as_deref().unwrap_or("acp");
    match state.api.reasoning_fabric.register_worker(
        &request.slot_id,
        &request.worker_id,
        kind,
        request.models,
    ) {
        Ok(registration) => json_response(
            StatusCode::OK,
            json!({ "ok": true, "registration": registration }),
        ),
        Err(err) => plane_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn handle_reasoning_unregister(
    State(state): State<Arc<FabricRouterState>>,
    body: Body,
) -> Response {
    let value = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return plane_error(StatusCode::BAD_REQUEST, err),
    };
    let request: ReasoningUnregisterRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(err) => {
            return plane_error(
                StatusCode::BAD_REQUEST,
                format!("invalid reasoning unregister request: {err}"),
            );
        }
    };
    let removed = state
        .api
        .reasoning_fabric
        .unregister_worker(&request.slot_id, &request.worker_id);
    json_response(StatusCode::OK, json!({ "ok": true, "removed": removed }))
}

async fn handle_reasoning_poll(
    State(state): State<Arc<FabricRouterState>>,
    body: Body,
) -> Response {
    let value = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return plane_error(StatusCode::BAD_REQUEST, err),
    };
    let request: ReasoningPollRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(err) => {
            return plane_error(
                StatusCode::BAD_REQUEST,
                format!("invalid reasoning poll request: {err}"),
            );
        }
    };
    let slot_id = request.slot_id.trim();
    if !is_valid_plane_id(slot_id) {
        return plane_error(
            StatusCode::BAD_REQUEST,
            format!("invalid reasoning slot id: {slot_id}"),
        );
    }
    if request.worker_id.trim().is_empty() {
        return plane_error(
            StatusCode::BAD_REQUEST,
            "worker_id must not be empty".to_string(),
        );
    }
    let wait_ms = request
        .wait_ms
        .unwrap_or(DEFAULT_WORKER_WAIT_MS)
        .min(MAX_WORKER_WAIT_MS);
    match state
        .api
        .reasoning_fabric
        .poll_next_task(
            slot_id,
            request.worker_id.trim(),
            Duration::from_millis(wait_ms),
        )
        .await
    {
        Ok(task) => json_response(StatusCode::OK, json!({ "ok": true, "task": task })),
        Err(err) => plane_error(StatusCode::NOT_FOUND, err),
    }
}

async fn handle_reasoning_respond(
    State(state): State<Arc<FabricRouterState>>,
    body: Body,
) -> Response {
    let value = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return plane_error(StatusCode::BAD_REQUEST, err),
    };
    let request: ReasoningRespondRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(err) => {
            return plane_error(
                StatusCode::BAD_REQUEST,
                format!("invalid reasoning respond request: {err}"),
            );
        }
    };
    match state.api.reasoning_fabric.complete_task(
        &request.task_id,
        &request.worker_id,
        request.result,
    ) {
        Ok(()) => json_response(StatusCode::OK, json!({ "ok": true })),
        Err(err) => plane_error(StatusCode::BAD_REQUEST, err),
    }
}

fn extract_bridge_token_and_body(parsed: Value, header_token: String) -> (String, Value) {
    if let Some(object) = parsed.as_object()
        && !object.contains_key("method")
        && let Some(token) = object.get("token").and_then(Value::as_str)
        && let Some(inner) = object.get("body")
    {
        return (token.trim().to_string(), inner.clone());
    }
    (header_token, parsed)
}

async fn handle_reasoning_mcp_bridge(
    State(state): State<Arc<FabricRouterState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let Some(pool) = state.api.mcp_pool.as_ref() else {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "mcp pool unavailable" }),
        );
    };
    let parsed = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return json_response(StatusCode::BAD_REQUEST, json!({ "error": err })),
    };
    let header_token = header_mcp_token(&headers);
    let (token, mut mcp_body) = extract_bridge_token_and_body(parsed, header_token);
    strip_callback(&mut mcp_body);
    let (status, output) = pool.handle_mcp_request(&token, mcp_body).await;
    json_response(status, output)
}

fn request_triggers_mcp_bridge(request: &ReasoningRpcRequest) -> bool {
    matches!(
        request,
        ReasoningRpcRequest::NewSession { .. }
            | ReasoningRpcRequest::LoadSession { .. }
            | ReasoningRpcRequest::Prompt { .. }
    )
}

async fn handle_reasoning_rpc(
    State(state): State<Arc<FabricRouterState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let parsed = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                reasoning_error_json(
                    "rpc",
                    Some(400),
                    format!("invalid reasoning rpc request: {err}"),
                    None,
                ),
            );
        }
    };
    let request: ReasoningRpcRequest = match serde_json::from_value(parsed) {
        Ok(request) => request,
        Err(err) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                reasoning_error_json(
                    "rpc",
                    Some(400),
                    format!("invalid reasoning rpc request: {err}"),
                    None,
                ),
            );
        }
    };
    let Some(driver) = state.api.local_driver.as_ref() else {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            reasoning_error_json(
                "spawn",
                Some(503),
                "no local reasoning driver configured".to_string(),
                None,
            ),
        );
    };
    let rpc_id = headers
        .get("x-molten-rpc-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned);
    let needs_relay = rpc_id.is_some() && request_triggers_mcp_bridge(&request);
    let mut rpc_guard: Option<ActiveRpcGuard> = None;
    let mut relay_url: Option<String> = None;
    if needs_relay {
        match state.relay.ensure_started().await {
            Ok(url) => {
                if let Some(rpc_id) = rpc_id.as_deref() {
                    rpc_guard = Some(state.relay.push_active_rpc(rpc_id));
                }
                relay_url = Some(url);
            }
            Err(err) => {
                return json_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    reasoning_error_json("spawn", Some(503), err, None),
                );
            }
        }
    }
    let log_path = state.api.state_dir.join("fabric-mcp.log");
    let result = execute_local_driver_rpc(
        driver.as_ref(),
        request,
        state.api.local_exe_path.as_deref(),
        relay_url.as_deref(),
        Some(log_path.as_path()),
    )
    .await;
    drop(rpc_guard);
    let value = serde_json::to_value(&result).unwrap_or_else(|_| {
        reasoning_error_json(
            "rpc",
            Some(500),
            "failed to encode reasoning rpc result".to_string(),
            None,
        )
    });
    json_response(StatusCode::OK, value)
}

async fn handle_local_relay(
    State(relay): State<Arc<LocalRelay>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let token = header_mcp_token(&headers);
    let mut parsed = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return json_response(StatusCode::BAD_REQUEST, json!({ "error": err })),
    };
    strip_callback(&mut parsed);
    let Some(rpc_id) = relay.current_rpc_id() else {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "no active reasoning rpc" }),
        );
    };
    let (_call, reply_rx) = match relay
        .api
        .reasoning_fabric
        .enqueue_remote_mcp_call(&rpc_id, &token, parsed)
    {
        Ok(pair) => pair,
        Err(err) => return json_response(StatusCode::BAD_REQUEST, json!({ "error": err })),
    };
    match reply_rx.await {
        Ok((status, response)) => {
            let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
            json_response(status, response)
        }
        Err(_) => json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "error": "remote mcp call canceled" }),
        ),
    }
}

async fn handle_reasoning_mcp_poll(
    State(state): State<Arc<FabricRouterState>>,
    uri: Uri,
) -> Response {
    let query = match Query::<McpPollQuery>::try_from_uri(&uri) {
        Ok(query) => query.0,
        Err(err) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({ "error": format!("invalid mcp-poll query: {err}") }),
            );
        }
    };
    let rpc_id = query.rpc_id.unwrap_or_default();
    let wait_ms = query
        .wait_ms
        .unwrap_or(MAX_REMOTE_MCP_WAIT_MS)
        .min(MAX_REMOTE_MCP_WAIT_MS);
    match state
        .api
        .reasoning_fabric
        .poll_remote_mcp_call(&rpc_id, Duration::from_millis(wait_ms))
        .await
    {
        Ok(Some(call)) => json_response(
            StatusCode::OK,
            serde_json::to_value(&call).unwrap_or(Value::Null),
        ),
        Ok(None) => Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(Body::empty())
            .unwrap_or_else(|_| Response::new(Body::empty())),
        Err(err) => json_response(StatusCode::BAD_REQUEST, json!({ "error": err })),
    }
}

async fn handle_reasoning_mcp_reply(
    State(state): State<Arc<FabricRouterState>>,
    body: Body,
) -> Response {
    let value = match read_json_value(body).await {
        Ok(value) => value,
        Err(err) => return plane_error(StatusCode::BAD_REQUEST, err),
    };
    let request: RemoteMcpReplyRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(err) => {
            return plane_error(
                StatusCode::BAD_REQUEST,
                format!("invalid mcp-reply request: {err}"),
            );
        }
    };
    match state.api.reasoning_fabric.complete_remote_mcp_call(
        &request.call_id,
        request.status.unwrap_or(200),
        request.response,
    ) {
        Ok(()) => json_response(StatusCode::OK, json!({ "ok": true })),
        Err(err) => plane_error(StatusCode::BAD_REQUEST, err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use molten_core::planes::PlaneEndpointSpec;
    use molten_core::session::BranchRecord;
    use molten_core::ssh_auth::{
        AUTHORIZED_KEYS_FILENAME, SshVerifyRequest, add_authorized_key_to_file,
        sign_challenge_with_ssh_keygen,
    };
    use std::net::IpAddr;
    use std::process::{Command, Stdio};

    fn test_state(
        key: &str,
        ssh_auth: Option<Arc<SshAuthVerifier>>,
        execution_fabric: Arc<ExecutionFabricRegistry>,
        vault_redaction: bool,
    ) -> Arc<FabricApiState> {
        Arc::new(FabricApiState {
            key: key.to_string(),
            ssh_auth,
            features: FeaturesConfig {
                vault_redaction,
                ..FeaturesConfig::default()
            },
            execution_fabric,
            reasoning_fabric: Arc::new(ReasoningFabricRegistry::new()),
            mcp_pool: None,
            local_driver: None,
            local_exe_path: None,
            state_dir: std::env::temp_dir(),
        })
    }

    fn test_state_with_state_dir(
        key: &str,
        execution_fabric: Arc<ExecutionFabricRegistry>,
        vault_redaction: bool,
        state_dir: PathBuf,
    ) -> Arc<FabricApiState> {
        let mut state = Arc::try_unwrap(test_state(key, None, execution_fabric, vault_redaction))
            .ok()
            .expect("fresh test state must be uniquely owned");
        state.state_dir = state_dir;
        Arc::new(state)
    }

    async fn post_plane_mcp(
        state: Arc<FabricApiState>,
        vault: Option<Arc<SessionVaultStore>>,
        plane: &str,
        peer_ip: Option<IpAddr>,
        headers: HeaderMap,
        payload: Value,
    ) -> (StatusCode, Value) {
        let plane_state = Arc::new(PlaneMcpState {
            api: state,
            vault,
            book: None,
            scope_create_lock: Mutex::new(()),
        });
        let response = handle_plane_mcp(
            State(plane_state),
            Path(plane.to_string()),
            MaybePeerIp(peer_ip),
            headers,
            Body::from(payload.to_string()),
        )
        .await;
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("plane mcp response body");
        let value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        (status, value)
    }

    fn generate_test_keypair(dir: &std::path::Path) -> (PathBuf, PathBuf) {
        let priv_path = dir.join("id_ed25519");
        let pub_path = dir.join("id_ed25519.pub");
        let status = Command::new("ssh-keygen")
            .args(["-t", "ed25519", "-N", "", "-C", "plane-mcp@test", "-f"])
            .arg(&priv_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("spawn ssh-keygen");
        assert!(status.success(), "ssh-keygen failed");
        (priv_path, pub_path)
    }

    fn ssh_endpoint(plane_id: &str, mcp_url: &str) -> PlaneEndpointSpec {
        PlaneEndpointSpec {
            plane_id: plane_id.to_string(),
            mcp_url: mcp_url.to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }
    }

    #[cfg(unix)]
    const FAKE_PLANE_SSH_SCRIPT: &str = r#"#!/usr/bin/env python3
import json
import sys

SPAWN_LOG = __SPAWN_LOG__
CALL_LOG = __CALL_LOG__
CATALOG_PATH = __CATALOG_PATH__

with open(SPAWN_LOG, "a", encoding="utf-8") as handle:
    handle.write(json.dumps({"argv": sys.argv[1:]}) + "\n")

with open(CATALOG_PATH, "r", encoding="utf-8") as handle:
    tools = json.load(handle)

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        message = json.loads(line)
    except Exception:
        continue
    message_id = message.get("id")
    if message_id is None:
        continue
    method = message.get("method")
    if method == "initialize":
        response = {
            "jsonrpc": "2.0",
            "id": message_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fake-plane-ssh", "version": "0.1"},
            },
        }
    elif method == "tools/list":
        response = {"jsonrpc": "2.0", "id": message_id, "result": {"tools": tools}}
    elif method == "tools/call":
        params = message.get("params") or {}
        name = params.get("name") or ""
        arguments = params.get("arguments")
        with open(CALL_LOG, "a", encoding="utf-8") as handle:
            handle.write(json.dumps({"name": name, "arguments": arguments}, sort_keys=True) + "\n")
        if name == "LeakSecret":
            text = "secret=sk-live-1234567890abcdef"
        else:
            text = "echo:" + str(name) + ":" + json.dumps(arguments, sort_keys=True)
        response = {
            "jsonrpc": "2.0",
            "id": message_id,
            "result": {"content": [{"type": "text", "text": text}], "isError": False},
        }
    else:
        response = {
            "jsonrpc": "2.0",
            "id": message_id,
            "error": {"code": -32601, "message": "unknown method"},
        }
    sys.stdout.write(json.dumps(response) + "\n")
    sys.stdout.flush()
"#;

    #[cfg(unix)]
    struct FakePlaneSsh {
        _dir: tempfile::TempDir,
        program: PathBuf,
        spawn_log: PathBuf,
        call_log: PathBuf,
    }

    #[cfg(unix)]
    impl FakePlaneSsh {
        fn new(tools: Value) -> Self {
            let dir = tempfile::tempdir().expect("fake plane ssh tempdir");
            let program = dir.path().join("fake-plane-ssh.py");
            let spawn_log = dir.path().join("spawns.jsonl");
            let call_log = dir.path().join("calls.jsonl");
            let catalog_path = dir.path().join("catalog.json");
            std::fs::write(
                &catalog_path,
                serde_json::to_vec(&tools).expect("serialize catalog"),
            )
            .expect("write catalog");
            let literal = |path: &PathBuf| {
                serde_json::to_string(&path.to_string_lossy().into_owned())
                    .expect("path string literal")
            };
            let script = FAKE_PLANE_SSH_SCRIPT
                .replace("__SPAWN_LOG__", &literal(&spawn_log))
                .replace("__CALL_LOG__", &literal(&call_log))
                .replace("__CATALOG_PATH__", &literal(&catalog_path));
            std::fs::write(&program, script).expect("write fake plane ssh script");
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
                    .expect("chmod fake plane ssh");
            }
            Self {
                _dir: dir,
                program,
                spawn_log,
                call_log,
            }
        }

        fn program(&self) -> PathBuf {
            self.program.clone()
        }

        fn spawn_count(&self) -> usize {
            std::fs::read_to_string(&self.spawn_log)
                .map(|text| text.lines().filter(|line| !line.trim().is_empty()).count())
                .unwrap_or(0)
        }

        fn calls(&self) -> Vec<Value> {
            std::fs::read_to_string(&self.call_log)
                .map(|text| {
                    text.lines()
                        .filter_map(|line| serde_json::from_str(line).ok())
                        .collect()
                })
                .unwrap_or_default()
        }
    }

    #[tokio::test]
    async fn plane_mcp_auth_gate_enforces_ssh_tokens() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (priv_ed, pub_ed) = generate_test_keypair(dir.path());
        let auth_keys_path = dir.path().join(AUTHORIZED_KEYS_FILENAME);
        add_authorized_key_to_file(
            &auth_keys_path,
            pub_ed.to_str().expect("pub path"),
            Some("plane-mcp"),
        )
        .expect("add authorized key");

        let verifier = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            0,
            true,
            "static-secret".to_string(),
        ));
        let state = test_state(
            "static-secret",
            Some(Arc::clone(&verifier)),
            Arc::new(ExecutionFabricRegistry::new()),
            false,
        );
        let initialize = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26" },
        });
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));
        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "exec_c",
            loopback,
            HeaderMap::new(),
            initialize.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(body.get("error").and_then(Value::as_str).is_some());

        let challenge = verifier.issue_challenge();
        let signature = sign_challenge_with_ssh_keygen(
            &challenge.challenge,
            Some(priv_ed.to_str().expect("priv path")),
        )
        .expect("sign challenge");
        let token = verifier
            .verify_challenge(SshVerifyRequest {
                challenge_id: challenge.challenge_id,
                signature,
            })
            .await
            .expect("verify ssh challenge");
        assert!(token.token.starts_with("molten_ssh_"));
        assert!(
            token.expires_at_ms > molten_core::store::now_ms() + 1_000_000_000_000,
            "persistent SSH token should not expire soon"
        );

        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            HeaderValue::from_str(&format!("Bearer {}", token.token)).expect("auth header"),
        );
        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "exec_c",
            loopback,
            headers.clone(),
            initialize,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["protocolVersion"], json!("2025-03-26"));
        assert_eq!(
            body["result"]["serverInfo"]["name"],
            json!("molten-plane-exec_c")
        );
        assert_eq!(body["result"]["capabilities"], json!({ "tools": {} }));

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "Bad Plane",
            loopback,
            headers.clone(),
            json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], json!(-32602));

        let restarted = Arc::new(SshAuthVerifier::new(
            dir.path().to_path_buf(),
            None,
            Vec::new(),
            0,
            false,
            "static-secret".to_string(),
        ));
        let nonlocal_state = test_state(
            "static-secret",
            Some(restarted),
            Arc::new(ExecutionFabricRegistry::new()),
            false,
        );
        let nonlocal_peer = Some(IpAddr::from([203, 0, 113, 9]));
        let initialize_again = json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "initialize",
            "params": {},
        });
        let (status, _) = post_plane_mcp(
            Arc::clone(&nonlocal_state),
            None,
            "exec_c",
            nonlocal_peer,
            HeaderMap::new(),
            initialize_again.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, body) = post_plane_mcp(
            nonlocal_state,
            None,
            "exec_c",
            nonlocal_peer,
            headers,
            initialize_again,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["protocolVersion"], json!("2024-11-05"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn plane_mcp_cold_wake_catalog_cache_and_idle_reap() {
        let ssh = FakePlaneSsh::new(json!([
            {
                "name": "Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            },
            {
                "name": "LeakSecret",
                "inputSchema": {
                    "type": "object",
                    "properties": {}
                }
            }
        ]));
        let cache = tempfile::tempdir().expect("cache dir");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_idle_timeout(Duration::from_millis(200));
        fabric.set_ssh_auth_defaults(None, Some(cache.path().to_path_buf()));
        fabric.set_endpoints(vec![ssh_endpoint(
            "cold_plane",
            "ssh://alice@builder.example/~/work/proj?harness=qodercli",
        )]);
        let state = test_state("static-secret", None, fabric.clone(), false);
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "missing_plane",
            loopback,
            HeaderMap::new(),
            json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["error"]["code"], json!(-32602));
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("missing_plane"))
        );

        let initialize = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "initialize",
            "params": { "protocolVersion": "2024-11-05" },
        });
        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_plane",
            loopback,
            HeaderMap::new(),
            initialize,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body["result"]["serverInfo"]["name"],
            json!("molten-plane-cold_plane")
        );

        let (status, _) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_plane",
            loopback,
            HeaderMap::new(),
            json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_plane",
            loopback,
            HeaderMap::new(),
            json!({ "jsonrpc": "2.0", "id": 3, "method": "ping" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"], json!({}));
        assert_eq!(
            ssh.spawn_count(),
            0,
            "initialize/notifications/ping must not wake cold ssh endpoint"
        );
        assert!(!fabric.has_warm_ssh_session("cold_plane"));
        assert!(!fabric.has_endpoint_catalog("cold_plane"));

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_plane",
            loopback,
            HeaderMap::new(),
            json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let tools = body["result"]["tools"].as_array().expect("tools array");
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0]["name"], json!("Read"));
        assert_eq!(ssh.spawn_count(), 1);
        assert!(fabric.has_warm_ssh_session("cold_plane"));
        assert!(fabric.has_endpoint_catalog("cold_plane"));

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_plane",
            loopback,
            HeaderMap::new(),
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "file_path": "a.rs" } },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["isError"], json!(false));
        let text = body["result"]["content"][0]["text"].as_str().expect("text");
        assert!(text.starts_with("echo:Read:"), "unexpected text: {text}");
        assert_eq!(ssh.spawn_count(), 1, "warm ssh pipe must be reused");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while fabric.has_warm_ssh_session("cold_plane") {
            assert!(
                tokio::time::Instant::now() < deadline,
                "warm ssh session was not reaped after idle timeout"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(fabric.has_endpoint_catalog("cold_plane"));
        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_plane",
            loopback,
            HeaderMap::new(),
            json!({ "jsonrpc": "2.0", "id": 6, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["tools"].as_array().map(Vec::len), Some(2));
        assert_eq!(
            ssh.spawn_count(),
            1,
            "cached catalog tools/list must not wake cold endpoint"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn plane_mcp_vault_roundtrip_scrubs_and_rehydrates() {
        const SECRET: &str = "sk-live-1234567890abcdef";
        let ssh = FakePlaneSsh::new(json!([
            {
                "name": "LeakSecret",
                "inputSchema": { "type": "object", "properties": {} }
            },
            {
                "name": "Echo",
                "inputSchema": {
                    "type": "object",
                    "properties": { "payload": { "type": "string" } }
                }
            }
        ]));
        let cache = tempfile::tempdir().expect("cache dir");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_idle_timeout(Duration::from_secs(30));
        fabric.set_ssh_auth_defaults(None, Some(cache.path().to_path_buf()));
        fabric.set_endpoints(vec![ssh_endpoint(
            "vault_plane",
            "ssh://alice@builder.example/~/vault",
        )]);
        let vault = Arc::new(SessionVaultStore::new());
        // Empty state_dir keeps resolve_plane_book() disabled so unheadered call 1 mints
        // handles in `plane:vault_plane` instead of a session in the shared temp state.db.
        let state = test_state_with_state_dir("static-secret", fabric, true, PathBuf::new());
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            Some(Arc::clone(&vault)),
            "vault_plane",
            loopback,
            HeaderMap::new(),
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "LeakSecret", "arguments": {} },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["isError"], json!(false));
        let first_text = body["result"]["content"][0]["text"]
            .as_str()
            .expect("text")
            .to_string();
        assert!(
            first_text.starts_with("secret=$MOLTEN_VAULT_"),
            "unexpected text: {first_text}"
        );
        assert!(!first_text.contains(SECRET), "secret leaked: {first_text}");
        let handle = first_text.trim_start_matches("secret=").to_string();

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            Some(Arc::clone(&vault)),
            "vault_plane",
            loopback,
            HeaderMap::new(),
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "Echo", "arguments": { "payload": handle } },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["isError"], json!(false));
        let second_text = body["result"]["content"][0]["text"]
            .as_str()
            .expect("text")
            .to_string();
        assert!(
            second_text.contains(&handle),
            "scrubbed echo should keep handle: {second_text}"
        );
        assert!(
            !second_text.contains(SECRET),
            "secret leaked in echo: {second_text}"
        );
        let calls = ssh.calls();
        let echo_call = calls.last().expect("echo call log");
        assert_eq!(echo_call["name"], json!("Echo"));
        assert_eq!(
            echo_call["arguments"]["payload"],
            json!(SECRET),
            "C must receive rehydrated plaintext"
        );

        let mut session_headers = HeaderMap::new();
        session_headers.insert("x-molten-session", HeaderValue::from_static("sess-vault-1"));
        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            Some(Arc::clone(&vault)),
            "vault_plane",
            loopback,
            session_headers.clone(),
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "LeakSecret", "arguments": {} },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let session_text = body["result"]["content"][0]["text"]
            .as_str()
            .expect("text")
            .to_string();
        assert!(
            session_text.starts_with("secret=$MOLTEN_VAULT_"),
            "unexpected text: {session_text}"
        );
        assert!(!session_text.contains(SECRET));
        let session_handle = session_text.trim_start_matches("secret=").to_string();

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            Some(Arc::clone(&vault)),
            "vault_plane",
            loopback,
            session_headers,
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "Echo", "arguments": { "payload": session_handle } },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let session_echo = body["result"]["content"][0]["text"]
            .as_str()
            .expect("text")
            .to_string();
        assert!(
            session_echo.contains(&session_handle),
            "unexpected echo: {session_echo}"
        );
        assert!(!session_echo.contains(SECRET));
        let calls = ssh.calls();
        assert_eq!(
            calls.last().expect("session echo call")["arguments"]["payload"],
            json!(SECRET),
            "explicit session handle must rehydrate to plaintext"
        );

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            Some(Arc::clone(&vault)),
            "vault_plane",
            loopback,
            HeaderMap::new(),
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "LeakSecret",
                    "arguments": {},
                    "_meta": { "sessionId": "sess-meta-1" },
                },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let meta_text = body["result"]["content"][0]["text"]
            .as_str()
            .expect("text")
            .to_string();
        assert!(
            meta_text.starts_with("secret=$MOLTEN_VAULT_"),
            "unexpected text: {meta_text}"
        );
        assert!(!meta_text.contains(SECRET));
        let meta_handle = meta_text.trim_start_matches("secret=").to_string();

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            Some(Arc::clone(&vault)),
            "vault_plane",
            loopback,
            HeaderMap::new(),
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "Echo",
                    "arguments": { "payload": meta_handle },
                    "_meta": { "sessionId": "sess-meta-1" },
                },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let meta_echo = body["result"]["content"][0]["text"]
            .as_str()
            .expect("text")
            .to_string();
        assert!(
            meta_echo.contains(&meta_handle),
            "unexpected meta echo: {meta_echo}"
        );
        assert!(!meta_echo.contains(SECRET));
        let calls = ssh.calls();
        assert_eq!(
            calls.last().expect("meta echo call")["arguments"]["payload"],
            json!(SECRET),
            "_meta.sessionId handle must rehydrate to plaintext"
        );

        let calls_before_cross = ssh.calls().len();
        let mut cross_headers = HeaderMap::new();
        cross_headers.insert("x-molten-session", HeaderValue::from_static("sess-cross-1"));
        let (status, body) = tokio::time::timeout(
            Duration::from_secs(3),
            post_plane_mcp(
                Arc::clone(&state),
                Some(Arc::clone(&vault)),
                "vault_plane",
                loopback,
                cross_headers,
                json!({
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": { "name": "Echo", "arguments": { "payload": handle } },
                }),
            ),
        )
        .await
        .expect("cross echo timed out");
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["isError"], json!(false));
        let cross_text = body["result"]["content"][0]["text"]
            .as_str()
            .expect("text")
            .to_string();
        assert!(
            cross_text.contains("$MOLTEN_VAULT_"),
            "cross-scope output should be scrubbed: {cross_text}"
        );
        assert!(!cross_text.contains(SECRET));
        let calls = ssh.calls();
        assert_eq!(
            calls.len(),
            calls_before_cross + 1,
            "explicit session must dispatch after plane-scope rehydration"
        );
        assert_eq!(
            calls.last().expect("cross echo call")["arguments"]["payload"],
            json!(SECRET),
            "explicit session must fall back to plane scope rehydration"
        );
    }

    #[tokio::test]
    async fn plane_mcp_router_exposes_path_and_rejects_get() {
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("exec_c", "worker-1", vec![json!({ "name": "Read" })])
            .expect("register worker");
        let state = test_state("static-secret", None, fabric, false);
        let app = plane_mcp_router(Arc::clone(&state), None);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/v1/planes/exec_c/mcp");
        let get_resp = client.get(&url).send().await.expect("GET plane mcp");
        assert_eq!(get_resp.status().as_u16(), 405);
        let post_resp = client
            .post(&url)
            .header("authorization", "Bearer static-secret")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {},
            }))
            .send()
            .await
            .expect("POST plane mcp");
        assert_eq!(post_resp.status().as_u16(), 200);
        let body: Value = post_resp.json().await.expect("json body");
        assert_eq!(
            body["result"]["serverInfo"]["name"],
            json!("molten-plane-exec_c")
        );
        server.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_2_cold_restart_dangling_vault_handle_blocks_dispatch() {
        let ssh = FakePlaneSsh::new(json!([
            {
                "name": "Write",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "file_path": { "type": "string" },
                        "content": { "type": "string" }
                    }
                }
            }
        ]));
        let cache = tempfile::tempdir().expect("cache dir");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_idle_timeout(Duration::from_secs(30));
        fabric.set_ssh_auth_defaults(None, Some(cache.path().to_path_buf()));
        fabric.set_endpoints(vec![ssh_endpoint(
            "vault_plane",
            "ssh://alice@builder.example/~/vault",
        )]);
        let state_dir = tempfile::tempdir().expect("state dir");
        let vault = Arc::new(SessionVaultStore::new());
        let state = test_state_with_state_dir(
            "static-secret",
            fabric,
            true,
            state_dir.path().to_path_buf(),
        );
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            Some(Arc::clone(&vault)),
            "vault_plane",
            loopback,
            HeaderMap::new(),
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "Write",
                    "arguments": {
                        "file_path": "notes.txt",
                        "content": "token=$MOLTEN_VAULT_0123456789ABCDEF"
                    }
                },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["isError"], json!(true));
        let text = body["result"]["content"][0]["text"].as_str().expect("text");
        assert!(
            text.contains("$MOLTEN_VAULT_0123456789ABCDEF"),
            "error must name the dangling handle: {text}"
        );
        assert!(
            text.contains("re-read the source on the execution plane first"),
            "error must include re-read guidance: {text}"
        );
        assert!(ssh.calls().is_empty(), "C must receive zero tool calls");
        assert_eq!(ssh.spawn_count(), 0, "fail-closed must not wake the plane");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_2_static_plane_mcp_rehydrates_latest_session_handle() {
        const SECRET: &str = "sk-live-1234567890abcdef";
        let ssh = FakePlaneSsh::new(json!([
            {
                "name": "Echo",
                "inputSchema": {
                    "type": "object",
                    "properties": { "payload": { "type": "string" } }
                }
            }
        ]));
        let cache = tempfile::tempdir().expect("cache dir");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_idle_timeout(Duration::from_secs(30));
        fabric.set_ssh_auth_defaults(None, Some(cache.path().to_path_buf()));
        fabric.set_endpoints(vec![ssh_endpoint(
            "vault_plane",
            "ssh://alice@builder.example/~/vault",
        )]);
        let state_dir = tempfile::tempdir().expect("state dir");
        let book = BranchBook::new(state_dir.path());
        book.put(BranchRecord {
            session_id: "sess-latest-001".to_string(),
            items: 2,
            turn_items: Some(2),
            v: Some(2),
            chain: "chain-latest".to_string(),
            reply: "reply-latest".to_string(),
            usage: None,
            model: "test-model".to_string(),
            backend: None,
            at: 2_000,
            instructions_fp: None,
            control_plane_fp: None,
            opening: None,
            client_session_fp: None,
            kept: None,
            deferred_notices: None,
            archived_at: None,
        });
        let vault = Arc::new(SessionVaultStore::new());
        let handle = vault.scrub_inbound_text("sess-latest-001", "Read", SECRET);
        assert!(handle.starts_with("$MOLTEN_VAULT_"));
        let state = test_state_with_state_dir(
            "static-secret",
            fabric,
            true,
            state_dir.path().to_path_buf(),
        );
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            Some(Arc::clone(&vault)),
            "vault_plane",
            loopback,
            HeaderMap::new(),
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "Echo", "arguments": { "payload": handle } },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["isError"], json!(false));
        let calls = ssh.calls();
        assert_eq!(
            calls.last().expect("echo call log")["arguments"]["payload"],
            json!(SECRET),
            "latest session handle must rehydrate to plaintext for C"
        );
        let echo_text = body["result"]["content"][0]["text"]
            .as_str()
            .expect("text")
            .to_string();
        assert!(
            !echo_text.contains(SECRET),
            "secret leaked in echo: {echo_text}"
        );
        let minted = echo_text
            .split("$MOLTEN_VAULT_")
            .nth(1)
            .map(|rest| format!("$MOLTEN_VAULT_{}", &rest[..16]))
            .expect("scrubbed echo must contain a vault handle");
        let mut probe = json!({ "payload": minted });
        assert_eq!(
            vault.rehydrate_outbound_json("sess-latest-001", &mut probe),
            1,
            "minted handle must migrate into the latest session scope"
        );
        assert_eq!(probe["payload"], json!(SECRET));
    }

    #[tokio::test]
    async fn wo_02_1_cold_live_worker_first_tools_list_refreshes_catalog() {
        let expected = vec![
            json!({
                "name": "Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }),
            json!({
                "name": "Bash",
                "inputSchema": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } }
                }
            }),
        ];
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("cold_live_plane", "worker-cold-1", Vec::new())
            .expect("register cold live worker");
        assert!(fabric.has_live_worker("cold_live_plane"));
        assert!(fabric.plane_tools("cold_live_plane").is_empty());
        let state = test_state("static-secret", None, fabric.clone(), false);
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_live_plane",
            loopback,
            HeaderMap::new(),
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2024-11-05" },
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body["result"]["serverInfo"]["name"],
            json!("molten-plane-cold_live_plane")
        );

        let (status, _) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_live_plane",
            loopback,
            HeaderMap::new(),
            json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);

        let (status, body) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_live_plane",
            loopback,
            HeaderMap::new(),
            json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"], json!({}));

        assert!(
            fabric
                .poll_next_call(
                    "cold_live_plane",
                    "worker-cold-1",
                    Duration::from_millis(50),
                )
                .await
                .expect("poll after handshake")
                .is_none(),
            "initialize/notifications/ping must not dispatch worker call"
        );

        let first_state = Arc::clone(&state);
        let first_task = tokio::spawn(async move {
            post_plane_mcp(
                first_state,
                None,
                "cold_live_plane",
                loopback,
                HeaderMap::new(),
                json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {} }),
            )
            .await
        });

        let claimed = fabric
            .poll_next_call("cold_live_plane", "worker-cold-1", Duration::from_secs(2))
            .await
            .expect("poll tools_list")
            .expect("tools_list call dispatched");
        assert_eq!(
            claimed.tool_name,
            molten_mcp::fabric::FABRIC_TOOLS_LIST_METHOD
        );
        assert_eq!(claimed.arguments, json!({}));

        fabric
            .complete_call(
                &claimed.call_id,
                "worker-cold-1",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": json!({ "tools": expected }).to_string(),
                    })],
                    is_error: false,
                },
            )
            .expect("complete tools_list probe");

        let (status, body) = first_task.await.expect("first tools/list task join");
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["tools"], json!(expected));
        assert_eq!(fabric.plane_tools("cold_live_plane"), expected);

        let (status, body) = tokio::time::timeout(
            Duration::from_secs(1),
            post_plane_mcp(
                Arc::clone(&state),
                None,
                "cold_live_plane",
                loopback,
                HeaderMap::new(),
                json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} }),
            ),
        )
        .await
        .expect("cached tools/list returns without blocking");
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["tools"], json!(expected));
        assert!(
            fabric
                .poll_next_call(
                    "cold_live_plane",
                    "worker-cold-1",
                    Duration::from_millis(50),
                )
                .await
                .expect("poll after cached tools/list")
                .is_none(),
            "second tools/list must hit cache without dispatching another RPC"
        );
    }

    #[tokio::test]
    async fn wo_02_1_cold_live_worker_tools_list_propagates_refresh_error() {
        const ERR_TEXT: &str = "harness exited early: stderr=missing token";
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("cold_err_plane", "worker-cold-err", Vec::new())
            .expect("register cold err worker");
        let state = test_state("static-secret", None, fabric.clone(), false);
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));

        let list_task = tokio::spawn(async move {
            post_plane_mcp(
                state,
                None,
                "cold_err_plane",
                loopback,
                HeaderMap::new(),
                json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
            )
            .await
        });

        let claimed = fabric
            .poll_next_call("cold_err_plane", "worker-cold-err", Duration::from_secs(2))
            .await
            .expect("poll tools_list error")
            .expect("tools_list call dispatched");
        assert_eq!(
            claimed.tool_name,
            molten_mcp::fabric::FABRIC_TOOLS_LIST_METHOD
        );

        fabric
            .complete_call(
                &claimed.call_id,
                "worker-cold-err",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": ERR_TEXT,
                    })],
                    is_error: true,
                },
            )
            .expect("complete tools_list error probe");

        let (status, body) = list_task.await.expect("tools/list error task join");
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["error"]["code"], json!(-32603));
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains(ERR_TEXT)),
            "unexpected error payload: {body}"
        );
        assert!(fabric.plane_tools("cold_err_plane").is_empty());
    }

    #[tokio::test]
    async fn wo_03_2_empty_db_direct_plane_mcp_creates_session_and_monotonic_seq() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "exec_c",
                "worker-exec-1",
                vec![json!({ "name": "Read" }), json!({ "name": "Echo" })],
            )
            .expect("register worker");
        let state = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric),
            false,
            state_dir.path().to_path_buf(),
        );
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));

        let call1_state = Arc::clone(&state);
        let call1_task = tokio::spawn(async move {
            post_plane_mcp(
                call1_state,
                None,
                "exec_c",
                loopback,
                HeaderMap::new(),
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "Read",
                        "arguments": { "file_path": "README.md" }
                    },
                }),
            )
            .await
        });
        let claimed1 = fabric
            .poll_next_call("exec_c", "worker-exec-1", Duration::from_secs(2))
            .await
            .expect("poll call 1")
            .expect("call 1 dispatched");
        fabric
            .complete_call(
                &claimed1.call_id,
                "worker-exec-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "hello molten" })],
                    is_error: false,
                },
            )
            .expect("complete call 1");
        let (status1, body1) = call1_task.await.expect("call 1 join");
        assert_eq!(status1, StatusCode::OK);
        assert_eq!(body1["result"]["isError"], json!(false));
        assert_eq!(body1["result"]["content"][0]["text"], json!("hello molten"));

        let call2_state = Arc::clone(&state);
        let call2_task = tokio::spawn(async move {
            post_plane_mcp(
                call2_state,
                None,
                "exec_c",
                loopback,
                HeaderMap::new(),
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "Echo",
                        "arguments": { "text": "boom" }
                    },
                }),
            )
            .await
        });
        let claimed2 = fabric
            .poll_next_call("exec_c", "worker-exec-1", Duration::from_secs(2))
            .await
            .expect("poll call 2")
            .expect("call 2 dispatched");
        fabric
            .complete_call(
                &claimed2.call_id,
                "worker-exec-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "disk offline" })],
                    is_error: true,
                },
            )
            .expect("complete call 2");
        let (status2, body2) = call2_task.await.expect("call 2 join");
        assert_eq!(status2, StatusCode::OK);
        assert_eq!(body2["result"]["isError"], json!(true));
        assert_eq!(body2["result"]["content"][0]["text"], json!("disk offline"));

        let reopened = BranchBook::new(state_dir.path());
        let branch = reopened
            .resolve_session_selector("latest")
            .expect("empty db must auto-create external session");
        assert_eq!(branch.opening.as_deref(), Some("exec_c:Read"));
        let batch = reopened
            .sync_session_events(&branch.session_id, 0, 10)
            .expect("sync session events");
        assert_eq!(batch.latest_seq, 2);
        assert_eq!(batch.events.len(), 2);
        assert_eq!(batch.events[0].seq, 1);
        assert_eq!(
            batch.events[0].kind,
            molten_core::session::SessionEventKind::PlaneToolExecution
        );
        assert_eq!(batch.events[0].plane_id.as_deref(), Some("exec_c"));
        assert_eq!(batch.events[0].tool_name.as_deref(), Some("Read"));
        assert_eq!(batch.events[0].is_error, Some(false));
        assert_eq!(batch.events[1].seq, 2);
        assert_eq!(
            batch.events[1].kind,
            molten_core::session::SessionEventKind::PlaneToolExecution
        );
        assert_eq!(batch.events[1].tool_name.as_deref(), Some("Echo"));
        assert_eq!(batch.events[1].is_error, Some(true));
    }

    fn read_state_db_bytes(dir: &std::path::Path) -> Vec<u8> {
        let mut bytes = Vec::new();
        for name in [
            molten_core::store::STATE_DB_FILENAME,
            "state.db-wal",
            "state.db-shm",
        ] {
            let path = dir.join(name);
            if path.is_file() {
                bytes.extend_from_slice(&std::fs::read(&path).expect("read state db file"));
            }
        }
        assert!(!bytes.is_empty(), "state.db must exist and be non-empty");
        bytes
    }

    fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
        !needle.is_empty()
            && haystack
                .windows(needle.len())
                .any(|window| window == needle)
    }

    #[tokio::test]
    async fn wo_03_2_vault_redacts_secrets_in_session_events_ledger_and_bounds_preview() {
        const ARG_SECRET: &str = "sk-live-1234567890abcdef";
        const OUT_SECRET_HEAD: &str = "sk-proj-abcdef1234567890";
        const OUT_SECRET_BOUNDARY: &str = "ghp_0123456789abcdefghij012345";

        let state_dir_on = tempfile::tempdir().expect("state dir on");
        let fabric_on = Arc::new(ExecutionFabricRegistry::new());
        fabric_on
            .register_worker("vault_c", "worker-vault-1", vec![json!({ "name": "Echo" })])
            .expect("register worker on");
        let vault_on = Arc::new(
            SessionVaultStore::with_state_dir(state_dir_on.path()).expect("persistent vault on"),
        );
        let state_on = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric_on),
            true,
            state_dir_on.path().to_path_buf(),
        );
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));

        let long_output = format!(
            "head={OUT_SECRET_HEAD} {} mid={OUT_SECRET_BOUNDARY} {}",
            "x".repeat(480),
            "y".repeat(600)
        );
        let call_state = Arc::clone(&state_on);
        let call_vault = Arc::clone(&vault_on);
        let task_on = tokio::spawn(async move {
            post_plane_mcp(
                call_state,
                Some(call_vault),
                "vault_c",
                loopback,
                HeaderMap::new(),
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "Echo",
                        "arguments": { "api_key": ARG_SECRET, "pad": "z".repeat(700) }
                    },
                }),
            )
            .await
        });
        let claimed = fabric_on
            .poll_next_call("vault_c", "worker-vault-1", Duration::from_secs(2))
            .await
            .expect("poll vault on")
            .expect("vault on dispatched");
        fabric_on
            .complete_call(
                &claimed.call_id,
                "worker-vault-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": long_output })],
                    is_error: false,
                },
            )
            .expect("complete vault on");
        let (status, body) = task_on.await.expect("vault on join");
        assert_eq!(status, StatusCode::OK);
        let resp_text = body["result"]["content"][0]["text"].as_str().expect("text");
        assert!(!resp_text.contains(OUT_SECRET_HEAD));
        assert!(!resp_text.contains(OUT_SECRET_BOUNDARY));
        let out_handle = resp_text
            .split("$MOLTEN_VAULT_")
            .nth(1)
            .map(|rest| format!("$MOLTEN_VAULT_{}", &rest[..16]))
            .expect("scrubbed response must contain a vault handle");

        assert!(!state_dir_on.path().join("session_events.json").exists());
        assert!(!state_dir_on.path().join("sessions.json").exists());
        let db_bytes_on = read_state_db_bytes(state_dir_on.path());
        for forbidden in [
            ARG_SECRET,
            OUT_SECRET_HEAD,
            OUT_SECRET_BOUNDARY,
            "sk-live-1234",
            "sk-proj-abcd",
            "ghp_01234567",
        ] {
            assert!(
                !contains_bytes(&db_bytes_on, forbidden.as_bytes()),
                "secret fragment '{forbidden}' leaked into state.db"
            );
        }
        let reopened_on = BranchBook::new(state_dir_on.path());
        let branch_on = reopened_on
            .resolve_session_selector("latest")
            .expect("latest session on");
        let batch_on = reopened_on
            .sync_session_events(&branch_on.session_id, 0, 10)
            .expect("sync on");
        assert_eq!(batch_on.events.len(), 1);
        let ev = &batch_on.events[0];
        assert!(ev.summary.chars().count() <= MAX_EVENT_SUMMARY_CHARS);
        let payload = ev.payload.as_ref().expect("event payload");
        assert_eq!(payload["planeId"], json!("vault_c"));
        assert_eq!(payload["toolName"], json!("Echo"));
        assert_eq!(payload["isError"], json!(false));
        let args_preview = payload["argumentsPreview"].as_str().expect("args preview");
        let output_preview = payload["outputPreview"].as_str().expect("output preview");
        assert!(args_preview.chars().count() <= MAX_EVENT_PREVIEW_CHARS);
        assert!(output_preview.chars().count() <= MAX_EVENT_PREVIEW_CHARS);
        assert!(args_preview.contains("$MOLTEN_VAULT_"));
        assert!(output_preview.contains("$MOLTEN_VAULT_"));
        assert!(
            !vault_on.status_snapshot(&branch_on.session_id).is_empty(),
            "vault_redaction=true must mint vault handles"
        );
        let events_debug_on = format!("{:?}", batch_on.events);
        for forbidden in [
            ARG_SECRET,
            OUT_SECRET_HEAD,
            OUT_SECRET_BOUNDARY,
            "sk-live-1234",
            "sk-proj-abcd",
            "ghp_01234567",
        ] {
            assert!(
                !events_debug_on.contains(forbidden),
                "secret fragment '{forbidden}' leaked into synced session events"
            );
        }

        // Simulate hub restart by reopening both the state handle and persistent vault from disk.
        let restarted_vault = Arc::new(
            SessionVaultStore::with_state_dir(state_dir_on.path()).expect("reopen vault on"),
        );
        let restarted_state = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric_on),
            true,
            state_dir_on.path().to_path_buf(),
        );
        let handle_for_restart = out_handle.clone();
        let restart_task = tokio::spawn(async move {
            post_plane_mcp(
                restarted_state,
                Some(restarted_vault),
                "vault_c",
                loopback,
                HeaderMap::new(),
                json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "Echo",
                        "arguments": { "payload": handle_for_restart }
                    },
                }),
            )
            .await
        });
        let claimed_restart = fabric_on
            .poll_next_call("vault_c", "worker-vault-1", Duration::from_secs(2))
            .await
            .expect("poll vault restart")
            .expect("vault restart dispatched");
        assert_eq!(
            claimed_restart.arguments["payload"],
            json!(OUT_SECRET_HEAD),
            "restarted persistent vault must rehydrate handle to original secret"
        );
        fabric_on
            .complete_call(
                &claimed_restart.call_id,
                "worker-vault-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": OUT_SECRET_HEAD })],
                    is_error: false,
                },
            )
            .expect("complete vault restart");
        let (restart_status, restart_body) = restart_task.await.expect("vault restart join");
        assert_eq!(restart_status, StatusCode::OK);
        let restart_text = restart_body["result"]["content"][0]["text"]
            .as_str()
            .expect("restart text");
        assert!(!restart_text.contains(OUT_SECRET_HEAD));

        let state_dir_off = tempfile::tempdir().expect("state dir off");
        let fabric_off = Arc::new(ExecutionFabricRegistry::new());
        fabric_off
            .register_worker("vault_c", "worker-vault-2", vec![json!({ "name": "Echo" })])
            .expect("register worker off");
        let vault_off = Arc::new(
            SessionVaultStore::with_state_dir(state_dir_off.path()).expect("persistent vault off"),
        );
        let state_off = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric_off),
            false,
            state_dir_off.path().to_path_buf(),
        );
        let off_state = Arc::clone(&state_off);
        let off_vault = Arc::clone(&vault_off);
        let task_off = tokio::spawn(async move {
            post_plane_mcp(
                off_state,
                Some(off_vault),
                "vault_c",
                loopback,
                HeaderMap::new(),
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "Echo",
                        "arguments": { "api_key": ARG_SECRET }
                    },
                }),
            )
            .await
        });
        let claimed_off = fabric_off
            .poll_next_call("vault_c", "worker-vault-2", Duration::from_secs(2))
            .await
            .expect("poll vault off")
            .expect("vault off dispatched");
        fabric_off
            .complete_call(
                &claimed_off.call_id,
                "worker-vault-2",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": OUT_SECRET_HEAD })],
                    is_error: false,
                },
            )
            .expect("complete vault off");
        let (status_off, body_off) = task_off.await.expect("vault off join");
        assert_eq!(status_off, StatusCode::OK);
        assert_eq!(
            body_off["result"]["content"][0]["text"],
            json!(OUT_SECRET_HEAD),
            "response behavior must remain unchanged when vault_redaction is false"
        );
        assert!(!state_dir_off.path().join("session_events.json").exists());
        assert!(!state_dir_off.path().join("sessions.json").exists());
        let reopened_off = BranchBook::new(state_dir_off.path());
        let branch_off = reopened_off
            .resolve_session_selector("latest")
            .expect("latest session off");
        let batch_off = reopened_off
            .sync_session_events(&branch_off.session_id, 0, 10)
            .expect("sync off");
        assert_eq!(batch_off.events.len(), 1);
        let ev_off = &batch_off.events[0];
        let payload_off = ev_off.payload.as_ref().expect("event payload off");
        assert_eq!(payload_off["planeId"], json!("vault_c"));
        assert_eq!(payload_off["toolName"], json!("Echo"));
        assert_eq!(payload_off["isError"], json!(false));
        let args_preview_off = payload_off["argumentsPreview"]
            .as_str()
            .expect("args preview off");
        let output_preview_off = payload_off["outputPreview"]
            .as_str()
            .expect("output preview off");
        assert!(
            args_preview_off.contains(ARG_SECRET),
            "vault_redaction=false must keep ledger arguments verbatim: {args_preview_off}"
        );
        assert!(
            output_preview_off.contains(OUT_SECRET_HEAD),
            "vault_redaction=false must keep ledger output verbatim: {output_preview_off}"
        );
        assert!(
            ev_off.summary.contains(OUT_SECRET_HEAD),
            "vault_redaction=false must keep ledger summary verbatim: {}",
            ev_off.summary
        );
        assert!(!ev_off.summary.contains("$MOLTEN_VAULT_"));
        assert!(!args_preview_off.contains("$MOLTEN_VAULT_"));
        assert!(!output_preview_off.contains("$MOLTEN_VAULT_"));
        assert!(
            vault_off.status_snapshot(&branch_off.session_id).is_empty(),
            "vault_redaction=false must mint zero vault handles"
        );
        assert!(
            vault_off.status_snapshot("plane:vault_c").is_empty(),
            "vault_redaction=false must mint zero default-scope vault handles"
        );
    }

    #[tokio::test]
    async fn wo_03_2_shared_branch_book_router_syncs_in_memory_and_headers() {
        const SECRET: &str = "sk-live-9876543210fedcba";
        let state_dir = tempfile::tempdir().expect("state dir");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("exec_s", "worker-shared-1", vec![json!({ "name": "Read" })])
            .expect("register worker");
        let shared_book = Arc::new(BranchBook::new(state_dir.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let state = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric),
            true,
            state_dir.path().to_path_buf(),
        );
        let app = plane_mcp_router_with_book(
            Arc::clone(&state),
            Some(Arc::clone(&vault)),
            Some(Arc::clone(&shared_book)),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/v1/planes/exec_s/mcp");

        let req1 = client
            .post(&url)
            .header("x-molten-session-id", "sess-header-1")
            .header("x-molten-subagent-session", "sub-agent-9")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "path": "a.rs" } },
            }))
            .send();
        let task1 = tokio::spawn(req1);
        let claimed1 = fabric
            .poll_next_call("exec_s", "worker-shared-1", Duration::from_secs(2))
            .await
            .expect("poll 1")
            .expect("call 1");
        fabric
            .complete_call(
                &claimed1.call_id,
                "worker-shared-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": SECRET })],
                    is_error: false,
                },
            )
            .expect("complete 1");
        let resp1: Value = task1
            .await
            .expect("join 1")
            .expect("http 1")
            .json()
            .await
            .expect("json 1");
        assert!(
            !resp1["result"]["content"][0]["text"]
                .to_string()
                .contains(SECRET)
        );

        let req2 = client
            .post(&url)
            .header("x-claude-code-session-id", "sess-header-1")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "path": "b.rs" } },
            }))
            .send();
        let task2 = tokio::spawn(req2);
        let claimed2 = fabric
            .poll_next_call("exec_s", "worker-shared-1", Duration::from_secs(2))
            .await
            .expect("poll 2")
            .expect("call 2");
        fabric
            .complete_call(
                &claimed2.call_id,
                "worker-shared-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "ok-b" })],
                    is_error: false,
                },
            )
            .expect("complete 2");
        let resp2: Value = task2
            .await
            .expect("join 2")
            .expect("http 2")
            .json()
            .await
            .expect("json 2");
        assert_eq!(resp2["result"]["content"][0]["text"], json!("ok-b"));

        let resp3: Value = client
            .post(&url)
            .header("x-molten-session-id", "sess-header-1")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "MissingTool", "arguments": {} },
            }))
            .send()
            .await
            .expect("http 3")
            .json()
            .await
            .expect("json 3");
        assert_eq!(resp3["result"]["isError"], json!(true));
        assert!(resp3["result"]["structuredContent"].is_null());

        let batch = shared_book
            .sync_session_events("sess-header-1", 0, 10)
            .expect("in-memory shared book must observe events immediately");
        assert_eq!(batch.latest_seq, 1);
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.events[0].seq, 1);
        assert_eq!(
            batch.events[0].subagent_session_id.as_deref(),
            Some("sub-agent-9")
        );
        assert!(!format!("{:?}", batch.events).contains(SECRET));

        let isolated = shared_book
            .grafted_session_for_scope("sess-header-1")
            .expect("unbound client scope header must allocate and graft an isolated session");
        assert_ne!(isolated.session_id, "sess-header-1");
        assert!(uuid::Uuid::parse_str(&isolated.session_id).is_ok());
        let isolated_batch = shared_book
            .sync_session_events(&isolated.session_id, 0, 10)
            .expect("sync isolated session events");
        assert_eq!(isolated_batch.latest_seq, 1);
        assert_eq!(isolated_batch.events.len(), 1);
        assert_eq!(isolated_batch.events[0].subagent_session_id, None);
        assert!(isolated_batch.events[0].summary.contains("ok-b"));
        server.abort();

        let compat_app = plane_mcp_router(Arc::clone(&state), None);
        let compat_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("compat bind");
        let compat_addr = compat_listener.local_addr().expect("compat addr");
        let compat_server = tokio::spawn(async move {
            let _ = axum::serve(
                compat_listener,
                compat_app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        let ping: Value = client
            .post(format!("http://{compat_addr}/v1/planes/exec_s/mcp"))
            .json(&json!({ "jsonrpc": "2.0", "id": 9, "method": "ping", "params": {} }))
            .send()
            .await
            .expect("compat ping")
            .json()
            .await
            .expect("compat json");
        assert_eq!(ping["result"], json!({}));
        compat_server.abort();
    }

    #[tokio::test]
    async fn wo_03_2_cold_worker_first_tools_list_filters_subagents_and_persists_catalog() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_state_dir(state_dir.path().to_path_buf());
        fabric
            .register_worker("cold_filter", "worker-filter-1", Vec::new())
            .expect("register cold filter worker");
        let state = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric),
            false,
            state_dir.path().to_path_buf(),
        );
        let loopback = Some(IpAddr::from([127, 0, 0, 1]));
        let raw_tools = vec![
            json!({ "name": "Agent" }),
            json!({ "name": "Task" }),
            json!({ "name": "mcp__local_mcp__Agent" }),
            json!({ "name": "Read" }),
            json!({ "name": "Bash" }),
        ];
        let expected = vec![json!({ "name": "Read" }), json!({ "name": "Bash" })];

        let list_state = Arc::clone(&state);
        let list_task = tokio::spawn(async move {
            post_plane_mcp(
                list_state,
                None,
                "cold_filter",
                loopback,
                HeaderMap::new(),
                json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
            )
            .await
        });
        let claimed = fabric
            .poll_next_call("cold_filter", "worker-filter-1", Duration::from_secs(2))
            .await
            .expect("poll tools_list")
            .expect("tools_list call dispatched");
        fabric
            .complete_call(
                &claimed.call_id,
                "worker-filter-1",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": json!({ "tools": raw_tools }).to_string(),
                    })],
                    is_error: false,
                },
            )
            .expect("complete tools_list");
        let (status, body) = list_task.await.expect("tools/list join");
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["result"]["tools"], json!(expected));

        let catalogs_path = state_dir.path().join("plane_catalogs.json");
        assert!(!catalogs_path.exists());
        let db = molten_core::store::StateDb::open(state_dir.path()).expect("open state db");
        let catalogs = db.load_plane_catalogs().expect("load plane catalogs");
        assert_eq!(catalogs.get("cold_filter"), Some(&expected));

        let (status2, body2) = post_plane_mcp(
            Arc::clone(&state),
            None,
            "cold_filter",
            loopback,
            HeaderMap::new(),
            json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(status2, StatusCode::OK);
        assert_eq!(body2["result"]["tools"], json!(expected));
        assert!(
            fabric
                .poll_next_call("cold_filter", "worker-filter-1", Duration::from_millis(50),)
                .await
                .expect("poll after cache")
                .is_none()
        );

        let reg_state = Arc::new(FabricApiState {
            key: "static-secret".to_string(),
            ssh_auth: None,
            features: FeaturesConfig {
                distributed_fabric: true,
                ..FeaturesConfig::default()
            },
            execution_fabric: Arc::clone(&fabric),
            reasoning_fabric: Arc::new(ReasoningFabricRegistry::new()),
            mcp_pool: None,
            local_driver: None,
            local_exe_path: None,
            state_dir: state_dir.path().to_path_buf(),
        });
        let fabric_app = fabric_router(reg_state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fabric router");
        let addr = listener.local_addr().expect("fabric router addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                fabric_app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        let reg_resp = reqwest::Client::new()
            .post(format!("http://{addr}/v1/fabric/planes/register"))
            .header("authorization", "Bearer static-secret")
            .json(&json!({
                "plane_id": "reg_filter",
                "worker_id": "worker-reg-1",
                "tools": [
                    { "name": "Agent" },
                    { "name": "Task" },
                    { "name": "Write" }
                ]
            }))
            .send()
            .await
            .expect("register request");
        assert_eq!(reg_resp.status().as_u16(), 200);
        assert!(!catalogs_path.exists());
        let catalogs_after = db
            .load_plane_catalogs()
            .expect("load plane catalogs after register");
        let expected_reg = vec![json!({ "name": "Write" })];
        assert_eq!(catalogs_after.get("reg_filter"), Some(&expected_reg));
        let reloaded_fabric = ExecutionFabricRegistry::new();
        reloaded_fabric.set_state_dir(state_dir.path().to_path_buf());
        reloaded_fabric
            .load_persisted_state(state_dir.path())
            .expect("load persisted catalogs into fresh registry");
        assert_eq!(reloaded_fabric.plane_tools("cold_filter"), expected);
        assert_eq!(reloaded_fabric.plane_tools("reg_filter"), expected_reg);
        server.abort();
    }

    #[tokio::test]
    async fn wo_03_2_fixes_session_pinned_before_dispatch_shared_inflight_and_single_exec_on_persist_failure()
     {
        let state_dir = tempfile::tempdir().expect("state dir");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "exec_pin",
                "worker-pin-1",
                vec![
                    json!({ "name": "WriteOnce" }),
                    json!({ "name": "SubRead" }),
                    json!({ "name": "RunOnce" }),
                ],
            )
            .expect("register worker");
        let shared_book = Arc::new(BranchBook::new(state_dir.path()));
        shared_book.put(BranchRecord {
            session_id: "sess-old".to_string(),
            items: 1,
            turn_items: Some(1),
            v: Some(2),
            chain: "chain-old".to_string(),
            reply: "ok".to_string(),
            usage: None,
            model: "test-model".to_string(),
            backend: None,
            at: 100,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some("old session".to_string()),
            client_session_fp: None,
            kept: None,
            deferred_notices: None,
            archived_at: None,
        });
        let state = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric),
            false,
            state_dir.path().to_path_buf(),
        );
        let app = plane_mcp_router_with_book(state, None, Some(Arc::clone(&shared_book)));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/v1/planes/exec_pin/mcp");

        // 1) Pin session before dispatch; switching `latest` mid-flight must not change ledger target.
        let req1 = client
            .post(&url)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "WriteOnce", "arguments": { "k": 1 } },
            }))
            .send();
        let task1 = tokio::spawn(req1);
        let claimed1 = fabric
            .poll_next_call("exec_pin", "worker-pin-1", Duration::from_secs(2))
            .await
            .expect("poll 1")
            .expect("call 1");
        assert_eq!(
            fabric.session_active_calls("sess-old"),
            vec!["WriteOnce".to_string()],
            "direct plane call must share in-flight state via ExecutionFabricRegistry"
        );
        shared_book.put(BranchRecord {
            session_id: "sess-new-latest".to_string(),
            items: 5,
            turn_items: Some(5),
            v: Some(2),
            chain: "chain-new".to_string(),
            reply: "ok".to_string(),
            usage: None,
            model: "test-model".to_string(),
            backend: None,
            at: 999,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some("new latest".to_string()),
            client_session_fp: None,
            kept: None,
            deferred_notices: None,
            archived_at: None,
        });
        fabric
            .complete_call(
                &claimed1.call_id,
                "worker-pin-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "written-once" })],
                    is_error: false,
                },
            )
            .expect("complete 1");
        let resp1: Value = task1
            .await
            .expect("join 1")
            .expect("http 1")
            .json()
            .await
            .expect("json 1");
        assert_eq!(resp1["result"]["isError"], json!(false));
        assert_eq!(shared_book.latest_session_seq("sess-old"), 1);
        assert_eq!(shared_book.latest_session_seq("sess-new-latest"), 0);
        assert!(fabric.session_active_calls("sess-old").is_empty());

        // 2) Grafted client scope + subagent header routes active calls and ledger into parent.
        shared_book
            .bind_client_scope_to_session("grafted-scope-direct", "sess-old")
            .expect("bind scope");
        let req2 = client
            .post(&url)
            .header("x-claude-code-session-id", "grafted-scope-direct")
            .header("x-molten-subagent-session", "sub-direct-1")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "SubRead", "arguments": {} },
            }))
            .send();
        let task2 = tokio::spawn(req2);
        let claimed2 = fabric
            .poll_next_call("exec_pin", "worker-pin-1", Duration::from_secs(2))
            .await
            .expect("poll 2")
            .expect("call 2");
        assert_eq!(
            fabric.session_active_calls("sess-old"),
            vec!["SubRead".to_string()],
            "subagent direct call must aggregate activeCalls into parent session"
        );
        fabric
            .complete_call(
                &claimed2.call_id,
                "worker-pin-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "sub-ok" })],
                    is_error: false,
                },
            )
            .expect("complete 2");
        let resp2: Value = task2
            .await
            .expect("join 2")
            .expect("http 2")
            .json()
            .await
            .expect("json 2");
        assert_eq!(resp2["result"]["isError"], json!(false));
        let batch_old = shared_book
            .sync_session_events("sess-old", 0, 10)
            .expect("sync sess-old");
        assert_eq!(batch_old.latest_seq, 2);
        assert_eq!(
            batch_old.events[1].subagent_session_id.as_deref(),
            Some("sub-direct-1")
        );

        // 3) Persistence failure after execution must execute exactly once and report non-retryable error.
        let _ = molten_core::store::StateDb::open(state_dir.path()).expect("open state db");
        let db_path = state_dir.path().join(molten_core::store::STATE_DB_FILENAME);
        let inject_status = Command::new("sqlite3")
            .arg(&db_path)
            .arg("CREATE TRIGGER abort_ev BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'disk_fail'); END;")
            .status()
            .expect("spawn sqlite3 to inject abort trigger");
        assert!(inject_status.success(), "sqlite3 CREATE TRIGGER failed");

        let exec_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let worker_count = Arc::clone(&exec_count);
        let worker_fabric = Arc::clone(&fabric);
        let worker_task = tokio::spawn(async move {
            while let Ok(Some(pending)) = worker_fabric
                .poll_next_call("exec_pin", "worker-pin-1", Duration::from_millis(300))
                .await
            {
                worker_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                worker_fabric
                    .complete_call(
                        &pending.call_id,
                        "worker-pin-1",
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "ran-once" })],
                            is_error: false,
                        },
                    )
                    .expect("complete once");
            }
        });
        let resp3: Value = client
            .post(&url)
            .header("x-molten-session-id", "sess-old")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "RunOnce", "arguments": {} },
            }))
            .send()
            .await
            .expect("http 3")
            .json()
            .await
            .expect("json 3");
        worker_task.await.expect("worker join");

        assert_eq!(
            exec_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "tool must execute exactly once even when ledger persistence fails"
        );
        assert_eq!(resp3["result"]["isError"], json!(true));
        assert_eq!(resp3["result"]["content"][0]["type"], json!("text"));
        assert_eq!(
            resp3["result"]["structuredContent"]["planeId"],
            json!("exec_pin")
        );
        let msg = resp3["result"]["content"][0]["text"].as_str().unwrap_or("");
        assert!(msg.contains("persist_failed"), "msg: {msg}");
        assert!(msg.contains("ALREADY EXECUTED"), "msg: {msg}");
        assert!(msg.contains("DO NOT retry"), "msg: {msg}");
        assert_eq!(resp3["result"]["content"][1]["text"], json!("ran-once"));
        assert_eq!(
            resp3["result"]["structuredContent"]["error"],
            json!("persist_failed")
        );
        assert_eq!(
            resp3["result"]["structuredContent"]["executed"],
            json!(true)
        );
        assert_eq!(
            resp3["result"]["structuredContent"]["retryable"],
            json!(false)
        );
        assert_eq!(
            resp3["result"]["structuredContent"]["doNotRetry"],
            json!(true)
        );
        assert_eq!(resp3["result"]["structuredContent"]["seq"], json!(0));
        assert_eq!(shared_book.latest_session_seq("sess-old"), 2);
        assert_eq!(
            shared_book
                .sync_session_events("sess-old", 0, 10)
                .expect("sync after abort")
                .events
                .len(),
            2
        );

        let drop_status = Command::new("sqlite3")
            .arg(&db_path)
            .arg("DROP TRIGGER abort_ev;")
            .status()
            .expect("spawn sqlite3 to drop abort trigger");
        assert!(drop_status.success(), "sqlite3 DROP TRIGGER failed");

        let req4 = client
            .post(&url)
            .header("x-molten-session-id", "sess-old")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "RunOnce", "arguments": {} },
            }))
            .send();
        let task4 = tokio::spawn(req4);
        let claimed4 = fabric
            .poll_next_call("exec_pin", "worker-pin-1", Duration::from_secs(2))
            .await
            .expect("poll 4")
            .expect("call 4");
        fabric
            .complete_call(
                &claimed4.call_id,
                "worker-pin-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "recovered" })],
                    is_error: false,
                },
            )
            .expect("complete 4");
        let resp4: Value = task4
            .await
            .expect("join 4")
            .expect("http 4")
            .json()
            .await
            .expect("json 4");
        assert_eq!(resp4["result"]["isError"], json!(false));
        assert_eq!(resp4["result"]["content"][0]["text"], json!("recovered"));
        assert_eq!(shared_book.latest_session_seq("sess-old"), 3);
        let batch_recovered = shared_book
            .sync_session_events("sess-old", 0, 10)
            .expect("sync after recovery");
        assert_eq!(batch_recovered.latest_seq, 3);
        assert_eq!(batch_recovered.events.len(), 3);
        assert_eq!(batch_recovered.events[2].seq, 3);
        assert_eq!(
            batch_recovered.events[2].tool_name.as_deref(),
            Some("RunOnce")
        );
        assert!(!state_dir.path().join("session_events.json").exists());
        assert!(!state_dir.path().join("sessions.json").exists());
        server.abort();
    }

    fn test_branch_record(
        session_id: &str,
        at: i64,
        client_session_fp: Option<&str>,
    ) -> BranchRecord {
        BranchRecord {
            session_id: session_id.to_string(),
            items: 1,
            turn_items: Some(1),
            v: Some(2),
            chain: format!("chain-{session_id}"),
            reply: "ok".to_string(),
            usage: None,
            model: "test-model".to_string(),
            backend: None,
            at,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some("existing".to_string()),
            client_session_fp: client_session_fp.map(ToOwned::to_owned),
            kept: None,
            deferred_notices: None,
            archived_at: None,
        }
    }

    #[tokio::test]
    async fn wo_03_2_fresh_client_scope_isolated_grafted_and_fail_closed_on_bind_error() {
        const EXISTING_SID: &str = "sess-existing-123";
        const SECRET: &str = "sk-live-abcdef0123456789";

        let state_dir = tempfile::tempdir().expect("state dir");
        let shared_book = Arc::new(BranchBook::new(state_dir.path()));
        shared_book.put(test_branch_record(EXISTING_SID, 100, None));
        let seed_seq = shared_book.append_session_event(
            EXISTING_SID,
            molten_core::session::SessionEventKind::PlaneToolExecution,
            Some("exec_iso".to_string()),
            Some("Seed".to_string()),
            Some(false),
            None,
            "exec_iso:Seed (ok)".to_string(),
            None,
        );
        assert_eq!(seed_seq, 1);

        let vault = Arc::new(SessionVaultStore::new());
        let existing_handle = vault.scrub_inbound_text(EXISTING_SID, "Seed", SECRET);
        assert!(existing_handle.starts_with("$MOLTEN_VAULT_"));

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("exec_iso", "worker-iso-1", vec![json!({ "name": "Echo" })])
            .expect("register worker");
        let state = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric),
            true,
            state_dir.path().to_path_buf(),
        );
        let app = plane_mcp_router_with_book(
            state,
            Some(Arc::clone(&vault)),
            Some(Arc::clone(&shared_book)),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/v1/planes/exec_iso/mcp");

        let call_with_scope = |scope: String, id: i64, text: String| {
            let client = client.clone();
            let url = url.clone();
            let fabric = Arc::clone(&fabric);
            async move {
                let task = tokio::spawn(async move {
                    client
                        .post(&url)
                        .header(MOLTEN_CLIENT_SCOPE_HEADER, scope)
                        .json(&json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "method": "tools/call",
                            "params": { "name": "Echo", "arguments": { "text": text } },
                        }))
                        .send()
                        .await
                        .expect("http send")
                        .json::<Value>()
                        .await
                        .expect("json decode")
                });
                let claimed = fabric
                    .poll_next_call("exec_iso", "worker-iso-1", Duration::from_secs(2))
                    .await
                    .expect("poll")
                    .expect("call dispatched");
                fabric
                    .complete_call(
                        &claimed.call_id,
                        "worker-iso-1",
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "ok" })],
                            is_error: false,
                        },
                    )
                    .expect("complete");
                task.await.expect("join")
            }
        };

        let result = tokio::time::timeout(Duration::from_secs(5), async {
            // 1) scope="latest" must allocate a brand-new UUID session and graft it.
            let resp_latest_1 = call_with_scope("latest".to_string(), 1, "first".to_string()).await;
            assert_eq!(resp_latest_1["result"]["isError"], json!(false));
            let latest_graft = shared_book
                .grafted_session_for_scope("latest")
                .expect("latest scope must persist graft");
            assert_ne!(latest_graft.session_id, EXISTING_SID);
            assert_ne!(latest_graft.session_id, "latest");
            assert!(uuid::Uuid::parse_str(&latest_graft.session_id).is_ok());
            assert_eq!(shared_book.latest_session_seq(EXISTING_SID), 1);
            assert_eq!(shared_book.latest_session_seq(&latest_graft.session_id), 1);

            // Second call with the same scope reuses the bound UUID session.
            let resp_latest_2 = call_with_scope("latest".to_string(), 2, "second".to_string()).await;
            assert_eq!(resp_latest_2["result"]["isError"], json!(false));
            let latest_graft_again = shared_book
                .grafted_session_for_scope("latest")
                .expect("latest graft retained");
            assert_eq!(latest_graft_again.session_id, latest_graft.session_id);
            assert_eq!(shared_book.latest_session_seq(&latest_graft.session_id), 2);
            assert_eq!(shared_book.latest_session_seq(EXISTING_SID), 1);

            // 2) scope matching an existing session prefix must not hijack it.
            let prefix_scope = "sess-exist";
            let resp_prefix_1 = call_with_scope(prefix_scope.to_string(), 3, "p1".to_string()).await;
            assert_eq!(resp_prefix_1["result"]["isError"], json!(false));
            let prefix_graft = shared_book
                .grafted_session_for_scope(prefix_scope)
                .expect("prefix scope must persist graft");
            assert_ne!(prefix_graft.session_id, EXISTING_SID);
            assert_ne!(prefix_graft.session_id, latest_graft.session_id);
            assert_ne!(prefix_graft.session_id, prefix_scope);
            assert!(uuid::Uuid::parse_str(&prefix_graft.session_id).is_ok());
            assert_eq!(shared_book.latest_session_seq(&prefix_graft.session_id), 1);
            assert_eq!(shared_book.latest_session_seq(EXISTING_SID), 1);

            let resp_prefix_2 = call_with_scope(prefix_scope.to_string(), 4, "p2".to_string()).await;
            assert_eq!(resp_prefix_2["result"]["isError"], json!(false));
            assert_eq!(shared_book.latest_session_seq(&prefix_graft.session_id), 2);

            // 3) Unbound scope equal to an existing session id must not rehydrate its vault handle.
            let resp_vault_block: Value = client
                .post(&url)
                .header(MOLTEN_CLIENT_SCOPE_HEADER, EXISTING_SID)
                .json(&json!({
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": { "name": "Echo", "arguments": { "text": existing_handle } },
                }))
                .send()
                .await
                .expect("http vault block")
                .json()
                .await
                .expect("json vault block");
            assert_eq!(resp_vault_block["result"]["isError"], json!(true));
            assert!(
                fabric
                    .poll_next_call("exec_iso", "worker-iso-1", Duration::from_millis(50))
                    .await
                    .expect("poll after vault block")
                    .is_none(),
                "isolated scope must never dispatch with another session's vault handle"
            );
            let same_name_graft = shared_book
                .grafted_session_for_scope(EXISTING_SID)
                .expect("graft written for same-name unbound scope");
            assert_ne!(same_name_graft.session_id, EXISTING_SID);

            // 3b) Unbound client scope must not rehydrate default plane-scope vault handles.
            let plane_handle = vault.scrub_inbound_text("plane:exec_iso", "Seed", SECRET);
            assert!(plane_handle.starts_with("$MOLTEN_VAULT_"));
            let http_plane_block = tokio::time::timeout(
                Duration::from_secs(3),
                client
                    .post(&url)
                    .header(MOLTEN_CLIENT_SCOPE_HEADER, "fresh-no-plane-scope")
                    .json(&json!({
                        "jsonrpc": "2.0",
                        "id": 7,
                        "method": "tools/call",
                        "params": { "name": "Echo", "arguments": { "text": plane_handle } },
                    }))
                    .send(),
            )
            .await
            .expect("plane-scope block timeout")
            .expect("http plane-scope block");
            assert_eq!(http_plane_block.status(), StatusCode::OK);
            let resp_plane_block: Value = tokio::time::timeout(
                Duration::from_secs(3),
                http_plane_block.json(),
            )
            .await
            .expect("plane-scope json timeout")
            .expect("json plane-scope block");
            assert_eq!(resp_plane_block["result"]["isError"], json!(true));
            let plane_block_msg = resp_plane_block["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("");
            assert!(
                plane_block_msg.contains(&plane_handle),
                "expected unresolved handle message, got: {plane_block_msg}"
            );
            assert!(
                fabric
                    .poll_next_call("exec_iso", "worker-iso-1", Duration::from_millis(50))
                    .await
                    .expect("poll after plane-scope block")
                    .is_none(),
                "unbound scope must never rehydrate plane-scope vault handles"
            );

            // 4) session_scope_grafts write failure must fail-closed with zero worker dispatch.
            let db_path = state_dir.path().join(molten_core::store::STATE_DB_FILENAME);
            let inject_status = Command::new("sqlite3")
                .arg(&db_path)
                .arg("CREATE TRIGGER abort_graft BEFORE INSERT ON session_scope_grafts BEGIN SELECT RAISE(ABORT, 'graft_fail'); END;")
                .status()
                .expect("spawn sqlite3 to inject graft trigger");
            assert!(inject_status.success(), "sqlite3 CREATE TRIGGER failed");

            let http_fail = tokio::time::timeout(
                Duration::from_secs(3),
                client
                    .post(&url)
                    .header(MOLTEN_CLIENT_SCOPE_HEADER, "fresh-fail-scope")
                    .json(&json!({
                        "jsonrpc": "2.0",
                        "id": 6,
                        "method": "tools/call",
                        "params": { "name": "Echo", "arguments": { "text": "blocked" } },
                    }))
                    .send(),
            )
            .await
            .expect("graft fail timeout")
            .expect("http graft fail");
            assert_eq!(http_fail.status(), StatusCode::OK);
            let resp_fail: Value = tokio::time::timeout(Duration::from_secs(3), http_fail.json())
                .await
                .expect("graft fail json timeout")
                .expect("json graft fail");
            assert_eq!(resp_fail["result"]["isError"], json!(true));
            let err_msg = resp_fail["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("");
            assert!(
                err_msg.contains("scope_bind_failed"),
                "expected scope_bind_failed error, got: {err_msg}"
            );
            assert!(shared_book.grafted_session_for_scope("fresh-fail-scope").is_none());
            assert!(
                fabric
                    .poll_next_call("exec_iso", "worker-iso-1", Duration::from_millis(50))
                    .await
                    .expect("poll after graft fail")
                    .is_none(),
                "graft bind failure must fail-closed before dispatching tool"
            );
            assert_eq!(shared_book.latest_session_seq(EXISTING_SID), 1);
        })
        .await;
        server.abort();
        result.expect("test timed out");
    }

    #[tokio::test]
    async fn wo_03_2_unavailable_tool_does_not_write_ledger_or_claim_executed() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let shared_book = Arc::new(BranchBook::new(state_dir.path()));
        shared_book.put(test_branch_record("sess-miss", 100, None));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "exec_miss",
                "worker-miss-1",
                vec![json!({ "name": "Read" })],
            )
            .expect("register worker");
        let state = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric),
            false,
            state_dir.path().to_path_buf(),
        );
        let plane_state = Arc::new(PlaneMcpState {
            api: state,
            vault: None,
            book: Some(Arc::clone(&shared_book)),
            scope_create_lock: Mutex::new(()),
        });
        let mut headers = HeaderMap::new();
        headers.insert(MOLTEN_SESSION_HEADER, HeaderValue::from_static("sess-miss"));

        let invoke = |plane_state: Arc<PlaneMcpState>, headers: HeaderMap| async move {
            let resp = handle_plane_mcp(
                State(plane_state),
                Path("exec_miss".to_string()),
                MaybePeerIp(Some(IpAddr::from([127, 0, 0, 1]))),
                headers,
                Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": { "name": "UnknownTool", "arguments": {} },
                    })
                    .to_string(),
                ),
            )
            .await;
            let status = resp.status();
            let bytes = to_bytes(resp.into_body(), usize::MAX)
                .await
                .expect("body bytes");
            let body = serde_json::from_slice::<Value>(&bytes).expect("json body");
            (status, body)
        };

        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let (status1, body1) = tokio::time::timeout(
                Duration::from_secs(3),
                invoke(Arc::clone(&plane_state), headers.clone()),
            )
            .await
            .expect("invoke 1 timed out");
            assert_eq!(status1, StatusCode::OK);
            assert_eq!(body1["result"]["isError"], json!(true));
            let msg1 = body1["result"]["content"][0]["text"].as_str().unwrap_or("");
            assert!(msg1.contains("not available"), "unexpected msg: {msg1}");
            assert!(!msg1.contains("persist_failed"), "unexpected msg: {msg1}");
            assert!(!msg1.contains("ALREADY EXECUTED"), "unexpected msg: {msg1}");
            assert!(body1["result"]["structuredContent"].is_null());
            assert_eq!(shared_book.latest_session_seq("sess-miss"), 0);

            let db_path = state_dir.path().join(molten_core::store::STATE_DB_FILENAME);
            let inject_status = Command::new("sqlite3")
                .arg(&db_path)
                .arg("CREATE TRIGGER abort_ev BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'disk_fail'); END;")
                .status()
                .expect("spawn sqlite3 to inject event trigger");
            assert!(inject_status.success(), "sqlite3 CREATE TRIGGER failed");

            let (status2, body2) = tokio::time::timeout(
                Duration::from_secs(3),
                invoke(Arc::clone(&plane_state), headers),
            )
            .await
            .expect("invoke 2 timed out");
            assert_eq!(status2, StatusCode::OK);
            assert_eq!(body2["result"]["isError"], json!(true));
            let msg2 = body2["result"]["content"][0]["text"].as_str().unwrap_or("");
            assert!(msg2.contains("not available"), "unexpected msg: {msg2}");
            assert!(!msg2.contains("persist_failed"), "unexpected msg: {msg2}");
            assert!(!msg2.contains("ALREADY EXECUTED"), "unexpected msg: {msg2}");
            assert!(body2["result"]["structuredContent"].is_null());
            assert_eq!(shared_book.latest_session_seq("sess-miss"), 0);
        })
        .await;
        result.expect("test timed out");
    }

    #[test]
    fn wo_03_2_session_selector_headers_and_meta_fallback_chain() {
        let dir = tempfile::tempdir().expect("state dir");
        let book = BranchBook::new(dir.path());
        book.put(test_branch_record("sess-grafted", 10, None));
        book.bind_client_scope_to_session("scope-grafted", "sess-grafted")
            .expect("bind graft");
        let fp_scope = "scope-fp";
        let fp_digest = text_fp(fp_scope);
        book.put(test_branch_record("sess-fp", 20, Some(&fp_digest)));
        book.put(test_branch_record("sess-raw", 30, Some("scope-raw")));

        let meta = json!({ "_meta": { "sessionId": "  meta-sid  " } });
        let blank_meta = json!({ "_meta": { "sessionId": "   " } });

        // Explicit MOLTEN_SESSION_HEADER beats legacy, client scope, and _meta.sessionId.
        let mut h = HeaderMap::new();
        h.insert(
            MOLTEN_SESSION_HEADER,
            HeaderValue::from_static("  explicit-1  "),
        );
        h.insert(
            LEGACY_MOLTEN_SESSION_HEADER,
            HeaderValue::from_static("legacy-1"),
        );
        h.insert(
            MOLTEN_CLIENT_SCOPE_HEADER,
            HeaderValue::from_static("scope-grafted"),
        );
        assert_eq!(
            extract_session_selector_with_book(&h, &meta, Some(&book)),
            SessionSelector::Explicit("explicit-1".to_string())
        );

        // Blank explicit header falls through to legacy header.
        let mut h = HeaderMap::new();
        h.insert(MOLTEN_SESSION_HEADER, HeaderValue::from_static("   "));
        h.insert(
            LEGACY_MOLTEN_SESSION_HEADER,
            HeaderValue::from_static("legacy-1"),
        );
        h.insert(
            MOLTEN_CLIENT_SCOPE_HEADER,
            HeaderValue::from_static("scope-grafted"),
        );
        assert_eq!(
            extract_session_selector_with_book(&h, &meta, Some(&book)),
            SessionSelector::Explicit("legacy-1".to_string())
        );

        // MOLTEN_CLIENT_SCOPE_HEADER beats CLIENT_SESSION_HEADERS.
        let mut h = HeaderMap::new();
        h.insert(
            MOLTEN_CLIENT_SCOPE_HEADER,
            HeaderValue::from_static("scope-primary"),
        );
        h.insert(
            "x-claude-code-session-id",
            HeaderValue::from_static("scope-secondary"),
        );
        assert_eq!(
            extract_header_client_scope(&h),
            Some("scope-primary".to_string())
        );

        // Bound scope (graft, hashed client_session_fp, raw client_session_fp) beats _meta.sessionId.
        for (scope, expected) in [
            ("scope-grafted", "sess-grafted"),
            (fp_scope, "sess-fp"),
            ("scope-raw", "sess-raw"),
        ] {
            let mut h = HeaderMap::new();
            h.insert(
                "x-claude-code-session-id",
                HeaderValue::from_str(scope).expect("header"),
            );
            assert_eq!(
                extract_session_selector_with_book(&h, &meta, Some(&book)),
                SessionSelector::Explicit(expected.to_string())
            );
        }

        // CLIENT_SESSION_HEADERS fallback works across configured headers.
        let mut h = HeaderMap::new();
        h.insert("x-session-affinity", HeaderValue::from_static("affinity-1"));
        assert_eq!(
            extract_header_client_scope(&h),
            Some("affinity-1".to_string())
        );
        assert_eq!(
            extract_session_selector_with_book(&h, &blank_meta, Some(&book)),
            SessionSelector::UnboundClientScope("affinity-1".to_string())
        );

        // Unbound client scope yields to _meta.sessionId when present.
        let mut h = HeaderMap::new();
        h.insert(
            MOLTEN_CLIENT_SCOPE_HEADER,
            HeaderValue::from_static("unbound-scope"),
        );
        assert_eq!(
            extract_session_selector_with_book(&h, &meta, Some(&book)),
            SessionSelector::Explicit("meta-sid".to_string())
        );
        assert_eq!(
            extract_session_selector_with_book(&h, &blank_meta, Some(&book)),
            SessionSelector::UnboundClientScope("unbound-scope".to_string())
        );

        // No headers falls back to _meta.sessionId or None.
        assert_eq!(
            extract_session_selector_with_book(&HeaderMap::new(), &meta, Some(&book)),
            SessionSelector::Explicit("meta-sid".to_string())
        );
        assert_eq!(
            extract_session_selector_with_book(&HeaderMap::new(), &blank_meta, Some(&book)),
            SessionSelector::None
        );
        assert_eq!(
            extract_meta_session_id(&json!({ "_meta": { "sessionId": 42 } })),
            None
        );
    }

    #[tokio::test]
    async fn wo_03_2_tools_list_refresh_error_and_empty_catalog_do_not_overwrite_cache() {
        async fn spawn_mock_mcp(
            status: StatusCode,
            payload: Value,
        ) -> (String, tokio::task::JoinHandle<()>) {
            let app = Router::new().route(
                "/mcp",
                post(move || {
                    let payload = payload.clone();
                    async move { json_response(status, payload) }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind mock mcp");
            let addr = listener.local_addr().expect("mock addr");
            let handle = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            (format!("http://{addr}/mcp"), handle)
        }

        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let state_dir = tempfile::tempdir().expect("state dir");
            let loopback = Some(IpAddr::from([127, 0, 0, 1]));

            let (err_url, err_server) = spawn_mock_mcp(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "error": "boom" }),
            )
            .await;
            let (empty_url, empty_server) = spawn_mock_mcp(
                StatusCode::OK,
                json!({ "jsonrpc": "2.0", "id": 1, "result": { "tools": [] } }),
            )
            .await;
            let (filtered_url, filtered_server) = spawn_mock_mcp(
                StatusCode::OK,
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "tools": [{ "name": "Agent" }] },
                }),
            )
            .await;

            let fabric = Arc::new(ExecutionFabricRegistry::new());
            fabric.set_state_dir(state_dir.path().to_path_buf());
            fabric.set_endpoints(vec![
                PlaneEndpointSpec {
                    plane_id: "ep_err".to_string(),
                    mcp_url: err_url,
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: None,
                },
                PlaneEndpointSpec {
                    plane_id: "ep_empty".to_string(),
                    mcp_url: empty_url,
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: None,
                },
                PlaneEndpointSpec {
                    plane_id: "ep_filtered".to_string(),
                    mcp_url: filtered_url,
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: None,
                },
            ]);
            fabric
                .register_worker("worker_filtered", "w-1", vec![json!({ "name": "Agent" })])
                .expect("register filtered worker");
            let state = test_state_with_state_dir(
                "static-secret",
                Arc::clone(&fabric),
                false,
                state_dir.path().to_path_buf(),
            );
            let list_req =
                json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} });

            // 1) refresh_endpoint_tools HTTP error returns -32603 and leaves catalog uncached.
            let (status, body) = post_plane_mcp(
                Arc::clone(&state),
                None,
                "ep_err",
                loopback,
                HeaderMap::new(),
                list_req.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body["error"]["code"], json!(-32603));
            assert!(!fabric.has_endpoint_catalog("ep_err"));
            assert!(fabric.plane_tools("ep_err").is_empty());

            // 2) refresh_endpoint_tools returning empty tools yields [] without error.
            let (status, body) = post_plane_mcp(
                Arc::clone(&state),
                None,
                "ep_empty",
                loopback,
                HeaderMap::new(),
                list_req.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body["result"]["tools"], json!([]));
            assert!(fabric.plane_tools("ep_empty").is_empty());

            // 3) Endpoint catalog containing only filtered subagent tools is sanitized to []
            // inside refresh_endpoint_tools (store_endpoint_tools writes []) and returns [] without
            // keeping Agent or persisting it.
            let (status, body) = post_plane_mcp(
                Arc::clone(&state),
                None,
                "ep_filtered",
                loopback,
                HeaderMap::new(),
                list_req.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body["result"]["tools"], json!([]));
            assert!(fabric.has_endpoint_catalog("ep_filtered"));
            assert!(fabric.plane_tools("ep_filtered").is_empty());

            // 4) Live worker whose registration and refresh return only filtered subagent tools
            // yields [] and never persists a catalog entry.
            assert!(fabric.plane_tools("worker_filtered").is_empty());
            let worker_state = Arc::clone(&state);
            let worker_task = tokio::spawn(async move {
                post_plane_mcp(
                    worker_state,
                    None,
                    "worker_filtered",
                    loopback,
                    HeaderMap::new(),
                    list_req,
                )
                .await
            });
            let claimed = fabric
                .poll_next_call("worker_filtered", "w-1", Duration::from_secs(2))
                .await
                .expect("poll worker_filtered tools_list")
                .expect("worker_filtered tools_list call dispatched");
            fabric
                .complete_call(
                    &claimed.call_id,
                    "w-1",
                    FabricToolOutcome {
                        content: vec![json!({
                            "type": "text",
                            "text": json!({ "tools": [{ "name": "Agent" }] }).to_string(),
                        })],
                        is_error: false,
                    },
                )
                .expect("complete worker_filtered tools_list");
            let (status, body) = worker_task.await.expect("worker_filtered join");
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body["result"]["tools"], json!([]));
            assert!(fabric.plane_tools("worker_filtered").is_empty());

            let db = molten_core::store::StateDb::open(state_dir.path()).expect("open state db");
            let catalogs = db.load_plane_catalogs().expect("load catalogs");
            assert!(!catalogs.contains_key("ep_err"));
            assert_eq!(catalogs.get("ep_empty"), Some(&Vec::new()));
            assert_eq!(catalogs.get("ep_filtered"), Some(&Vec::new()));
            assert!(!catalogs.contains_key("worker_filtered"));

            err_server.abort();
            empty_server.abort();
            filtered_server.abort();
        })
        .await;
        result.expect("test timed out");
    }

    #[tokio::test]
    async fn wo_03_2_tool_result_non_text_blocks_and_empty_output_preview() {
        assert_eq!(extract_result_preview_text(&json!({})), "");
        assert_eq!(
            extract_result_preview_text(&json!({
                "content": [
                    { "type": "text", "text": "hello" },
                    { "type": "image", "mimeType": "image/png", "data": "abcd" },
                    { "type": "text" },
                    42
                ]
            })),
            "hello\n{\"data\":\"abcd\",\"mimeType\":\"image/png\",\"type\":\"image\"}\n{\"type\":\"text\"}\n42"
        );

        let state_dir = tempfile::tempdir().expect("state dir");
        let shared_book = Arc::new(BranchBook::new(state_dir.path()));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("exec_blk", "worker-blk-1", vec![json!({ "name": "Emit" })])
            .expect("register worker");
        let vault = Arc::new(SessionVaultStore::new());
        let state = test_state_with_state_dir(
            "static-secret",
            Arc::clone(&fabric),
            true,
            state_dir.path().to_path_buf(),
        );
        let plane_state = Arc::new(PlaneMcpState {
            api: state,
            vault: Some(vault),
            book: Some(Arc::clone(&shared_book)),
            scope_create_lock: Mutex::new(()),
        });
        let mut headers = HeaderMap::new();
        headers.insert(MOLTEN_SESSION_HEADER, HeaderValue::from_static("sess-blk"));

        let run_call = |id: i64, outcome: FabricToolOutcome| {
            let plane_state = Arc::clone(&plane_state);
            let headers = headers.clone();
            let fabric = Arc::clone(&fabric);
            async move {
                let task = tokio::spawn(async move {
                    let resp = handle_plane_mcp(
                        State(plane_state),
                        Path("exec_blk".to_string()),
                        MaybePeerIp(Some(IpAddr::from([127, 0, 0, 1]))),
                        headers,
                        Body::from(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "method": "tools/call",
                                "params": { "name": "Emit", "arguments": {} },
                            })
                            .to_string(),
                        ),
                    )
                    .await;
                    let bytes = to_bytes(resp.into_body(), usize::MAX)
                        .await
                        .expect("body bytes");
                    serde_json::from_slice::<Value>(&bytes).expect("json body")
                });
                let claimed = fabric
                    .poll_next_call("exec_blk", "worker-blk-1", Duration::from_secs(2))
                    .await
                    .expect("poll")
                    .expect("call dispatched");
                fabric
                    .complete_call(&claimed.call_id, "worker-blk-1", outcome)
                    .expect("complete");
                task.await.expect("join")
            }
        };

        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let mixed_blocks = vec![
                json!({ "type": "image", "mimeType": "image/png", "data": "iVBOR" }),
                json!({ "type": "text" }),
                json!(7),
                json!({ "type": "text", "text": "caption" }),
            ];
            let resp1 = run_call(
                1,
                FabricToolOutcome {
                    content: mixed_blocks.clone(),
                    is_error: false,
                },
            )
            .await;
            assert_eq!(resp1["result"]["content"], json!(mixed_blocks));

            let resp2 = run_call(
                2,
                FabricToolOutcome {
                    content: Vec::new(),
                    is_error: false,
                },
            )
            .await;
            assert_eq!(resp2["result"]["content"], json!([]));
            assert_eq!(resp2["result"]["isError"], json!(false));

            let batch = shared_book
                .sync_session_events("sess-blk", 0, 10)
                .expect("sync blk events");
            assert_eq!(batch.events.len(), 2);
            let out1 = batch.events[0].payload.as_ref().expect("payload 1")["outputPreview"]
                .as_str()
                .expect("output preview 1");
            assert!(
                out1.contains("iVBOR"),
                "non-text block must appear in preview: {out1}"
            );
            assert!(
                out1.contains("caption"),
                "text block must appear in preview: {out1}"
            );
            assert!(batch.events[0].summary.contains(": "));

            assert_eq!(batch.events[1].summary, "exec_blk:Emit (ok)");
            assert_eq!(
                batch.events[1].payload.as_ref().expect("payload 2")["outputPreview"],
                json!("")
            );
        })
        .await;
        result.expect("test timed out");
    }

    #[test]
    fn wo_03_2_truncate_chars_boundaries_and_utf8() {
        assert_eq!(truncate_chars("abcdef", 0), "");
        assert_eq!(truncate_chars("abcdef", 1), "a");
        assert_eq!(truncate_chars("abcdef", 2), "ab");
        assert_eq!(truncate_chars("abcdef", 3), "abc");
        assert_eq!(truncate_chars("ab", 3), "ab");
        assert_eq!(truncate_chars("abc", 3), "abc");
        assert_eq!(truncate_chars("abcd", 4), "abcd");
        assert_eq!(truncate_chars("abcde", 4), "a...");
        assert_eq!(truncate_chars("你好世界测试", 5), "你好...");
    }

    #[tokio::test]
    async fn wo_03_2_empty_state_dir_runs_without_branch_book() {
        const SECRET: &str = "sk-live-memonly1234567890";
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("exec_mem", "worker-mem-1", vec![json!({ "name": "Echo" })])
            .expect("register worker");
        let vault = Arc::new(SessionVaultStore::new());
        let state =
            test_state_with_state_dir("static-secret", Arc::clone(&fabric), true, PathBuf::new());
        let plane_state = PlaneMcpState {
            api: Arc::clone(&state),
            vault: Some(Arc::clone(&vault)),
            book: None,
            scope_create_lock: Mutex::new(()),
        };
        assert!(resolve_plane_book(&plane_state).is_none());
        assert!(latest_vault_session(&plane_state).is_none());

        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let mut headers = HeaderMap::new();
            headers.insert(
                MOLTEN_CLIENT_SCOPE_HEADER,
                HeaderValue::from_static("mem-scope-1"),
            );
            let task1 = tokio::spawn(post_plane_mcp(
                Arc::clone(&state),
                Some(Arc::clone(&vault)),
                "exec_mem",
                Some(IpAddr::from([127, 0, 0, 1])),
                headers.clone(),
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": { "name": "Echo", "arguments": {} },
                }),
            ));
            let claimed1 = fabric
                .poll_next_call("exec_mem", "worker-mem-1", Duration::from_secs(2))
                .await
                .expect("poll 1")
                .expect("call 1");
            fabric
                .complete_call(
                    &claimed1.call_id,
                    "worker-mem-1",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": SECRET })],
                        is_error: false,
                    },
                )
                .expect("complete 1");
            let (status1, body1) = task1.await.expect("join 1");
            assert_eq!(status1, StatusCode::OK);
            let handle = body1["result"]["content"][0]["text"]
                .as_str()
                .expect("handle text")
                .to_string();
            assert!(handle.starts_with("$MOLTEN_VAULT_"));

            let task2 = tokio::spawn(post_plane_mcp(
                Arc::clone(&state),
                Some(Arc::clone(&vault)),
                "exec_mem",
                Some(IpAddr::from([127, 0, 0, 1])),
                headers,
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": { "name": "Echo", "arguments": { "payload": handle } },
                }),
            ));
            let claimed2 = fabric
                .poll_next_call("exec_mem", "worker-mem-1", Duration::from_secs(2))
                .await
                .expect("poll 2")
                .expect("call 2");
            assert_eq!(claimed2.arguments["payload"], json!(SECRET));
            fabric
                .complete_call(
                    &claimed2.call_id,
                    "worker-mem-1",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "done" })],
                        is_error: false,
                    },
                )
                .expect("complete 2");
            let (status2, body2) = task2.await.expect("join 2");
            assert_eq!(status2, StatusCode::OK);
            assert_eq!(body2["result"]["content"][0]["text"], json!("done"));
        })
        .await;
        result.expect("test timed out");
    }

    #[test]
    fn wo_03_03_2_ensure_isolated_client_scope_session_reuses_bound_scope() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let book = Arc::new(BranchBook::new(state_dir.path()));
        let state = test_state_with_state_dir(
            "static-secret",
            Arc::new(ExecutionFabricRegistry::new()),
            false,
            state_dir.path().to_path_buf(),
        );
        let plane_state = PlaneMcpState {
            api: state,
            vault: None,
            book: Some(Arc::clone(&book)),
            scope_create_lock: Mutex::new(()),
        };

        let created =
            ensure_isolated_client_scope_session(&plane_state, &book, "scope-reuse", "exec:Echo")
                .expect("create isolated session");
        assert!(uuid::Uuid::parse_str(&created).is_ok());

        let reused =
            ensure_isolated_client_scope_session(&plane_state, &book, "scope-reuse", "exec:Other")
                .expect("reuse bound isolated session");
        assert_eq!(reused, created);
        assert_eq!(
            book.grafted_session_for_scope("scope-reuse")
                .map(|branch| branch.session_id),
            Some(created)
        );
    }

    #[test]
    fn wo_03_03_2_is_filtered_plane_tool_covers_bare_local_and_namespaced_subagents() {
        for bare in [
            "Agent",
            "Task",
            "create_team_task",
            "subagent",
            "spawn_agent",
            "dispatch_agent",
        ] {
            assert!(
                is_filtered_plane_tool(bare),
                "bare tool must be filtered: {bare}"
            );
        }
        for local in ["mcp__local_mcp__Agent", "mcp__local_mcp__Task"] {
            assert!(
                is_filtered_plane_tool(local),
                "local_mcp prefixed tool must be filtered: {local}"
            );
        }
        assert!(is_filtered_plane_tool("mcp__other__Agent"));
        for allowed in ["Read", "Bash", "mcp__local_mcp__Read", "mcp__other__Write"] {
            assert!(
                !is_filtered_plane_tool(allowed),
                "non-subagent tool must not be filtered: {allowed}"
            );
        }

        let filtered = filter_plane_tools(vec![
            json!({ "name": "Agent" }),
            json!({ "name": "mcp__local_mcp__Task" }),
            json!({ "name": "mcp__other__spawn_agent" }),
            json!({ "name": "Read" }),
            json!({ "description": "nameless" }),
        ]);
        assert_eq!(
            filtered,
            vec![
                json!({ "name": "Read" }),
                json!({ "description": "nameless" })
            ]
        );
    }
}
