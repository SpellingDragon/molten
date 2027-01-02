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
use axum::extract::{ConnectInfo, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use molten_core::config::FeaturesConfig;
use molten_core::planes::is_valid_plane_id;
use molten_core::ssh_auth::SshAuthVerifier;
use molten_core::translate::ModelEntry;
use molten_drivers::ReasoningDriver;
use molten_drivers::peer::{
    ReasoningFabricRegistry, ReasoningRpcRequest, ReasoningRpcResult, execute_local_driver_rpc,
};
use molten_mcp::fabric::{ExecutionFabricRegistry, FabricToolOutcome};
use molten_mcp::pool::McpPoolManager;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::auth::authorize_request;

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

    #[tokio::test]
    async fn fabric_router_register_filters_subagents_and_persists_catalog() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_state_dir(state_dir.path().to_path_buf());
        let catalogs_path = state_dir.path().join("plane_catalogs.json");
        let db = molten_core::store::StateDb::open(state_dir.path()).expect("open state db");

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
        assert_eq!(reloaded_fabric.plane_tools("reg_filter"), expected_reg);
        server.abort();
    }
}
