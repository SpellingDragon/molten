//! Distributed fabric HTTP gateway: execution-plane worker registration and
//! long-poll dispatch, reasoning-worker registration and task dispatch, direct
//! peer reasoning RPC with companion MCP callback bridge, and cross-node MCP
//! relay endpoints.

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
use molten_core::planes::is_valid_plane_id;
use molten_core::session::BranchBook;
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
}

pub fn plane_mcp_router(
    state: Arc<FabricApiState>,
    vault: Option<Arc<SessionVaultStore>>,
) -> Router {
    let plane_state = Arc::new(PlaneMcpState { api: state, vault });
    Router::new()
        .route(
            "/v1/planes/:plane_id/mcp",
            post(handle_plane_mcp).get(handle_plane_mcp_get),
        )
        .with_state(plane_state)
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
fn latest_vault_session(state: &FabricApiState) -> Option<String> {
    if state.state_dir.as_os_str().is_empty() {
        return None;
    }
    let branch = BranchBook::new(&state.state_dir)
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
                    let tools = fabric.plane_tools(plane);
                    if tools.is_empty() {
                        match fabric.refresh_worker_tools(plane).await {
                            Ok(tools) => jsonrpc_result(id, json!({ "tools": tools })),
                            Err(err) => jsonrpc_error(id, -32603, err),
                        }
                    } else {
                        jsonrpc_result(id, json!({ "tools": tools }))
                    }
                } else if fabric.endpoint(plane).is_some()
                    && !fabric.has_endpoint_catalog(plane)
                    && let Err(err) = fabric.refresh_endpoint_tools(plane).await
                {
                    jsonrpc_error(id, -32603, err)
                } else {
                    let tools = fabric.plane_tools(plane);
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
            let explicit_session = headers
                .get("x-molten-session")
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(ToOwned::to_owned)
                .or_else(|| {
                    params
                        .get("_meta")
                        .and_then(|meta| meta.get("sessionId"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(ToOwned::to_owned)
                });
            let default_scope = format!("plane:{plane}");
            let active_scope = explicit_session.as_deref().unwrap_or(&default_scope);
            let vault_store = state
                .vault
                .as_deref()
                .filter(|_| state.api.features.vault_redaction);
            let latest_session = if explicit_session.is_none() && vault_store.is_some() {
                latest_vault_session(state.api.as_ref())
            } else {
                None
            };
            if let Some(vault_store) = vault_store {
                if let Some(sid) = explicit_session.as_deref() {
                    vault_store.rehydrate_outbound_json(sid, &mut arguments);
                }
                vault_store.rehydrate_outbound_json(&default_scope, &mut arguments);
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
            let result = match outcome {
                Some(FabricToolOutcome {
                    mut content,
                    is_error,
                }) => {
                    if let Some(vault_store) = vault_store {
                        for block in content.iter_mut() {
                            let Some(block_object) = block.as_object_mut() else {
                                continue;
                            };
                            if block_object.get("type").and_then(Value::as_str) != Some("text") {
                                continue;
                            }
                            let Some(text) = block_object.get("text").and_then(Value::as_str)
                            else {
                                continue;
                            };
                            let scrubbed =
                                vault_store.scrub_inbound_text(active_scope, tool_name, text);
                            block_object.insert("text".to_string(), Value::String(scrubbed));
                        }
                        if explicit_session.is_none()
                            && let Some(latest_sid) = latest_session.as_deref()
                        {
                            vault_store.migrate_session(&default_scope, latest_sid);
                        }
                    }
                    json!({ "content": content, "isError": is_error })
                }
                None => json!({
                    "content": [{
                        "type": "text",
                        "text": format!(
                            "tool '{tool_name}' is not available on execution plane '{plane}'"
                        ),
                    }],
                    "isError": true,
                }),
            };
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
        Ok(registration) => json_response(
            StatusCode::OK,
            json!({ "ok": true, "registration": registration }),
        ),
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
        let plane_state = Arc::new(PlaneMcpState { api: state, vault });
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
        let state = test_state("static-secret", None, fabric, true);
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

        let mut cross_headers = HeaderMap::new();
        cross_headers.insert("x-molten-session", HeaderValue::from_static("sess-cross-1"));
        let (status, body) = post_plane_mcp(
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
        )
        .await;
        assert_eq!(status, StatusCode::OK);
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
}
