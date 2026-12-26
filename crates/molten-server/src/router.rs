use std::collections::{BTreeMap, HashMap, HashSet};
use std::convert::Infallible;
use std::env;
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use axum::response::Response;
use axum::routing::{get, post};
use futures_util::StreamExt;
use molten_core::config::{MoltenConfig, ReasoningSlotMode, UpstreamKind};
use molten_core::context_store::ContextStore;
use molten_core::hook_gate::{hook_decision, prepare_mcp_only_workspace};
use molten_core::planes::{
    MOLTEN_CLIENT_MCP_PARAM_KEY, MOLTEN_PLANES_HEADER, MOLTEN_PLANES_JSON_HEADER,
    SessionPlaneBindings, is_valid_plane_id,
};
use molten_core::protocol::{DownstreamProtocol, format_error_body, normalize_inbound_request};
use molten_core::session::{BranchBook, MOLTEN_SESSION_HEADER};
use molten_core::ssh_auth::SshAuthVerifier;
use molten_core::store::{RequestLogger, ensure_dir_0700, home_dir, is_loopback_host, now_ms};
use molten_core::tasks::TaskLedger;
use molten_core::trace::TraceRecorder;
use molten_core::translate::{ModelEntry, base_models, estimate_window_tokens};
use molten_core::vault::SessionVaultStore;
use molten_drivers::ReasoningDriver;
use molten_drivers::acp::{AcpHarnessDriver, write_dsh_patch_file};
use molten_drivers::claude_code::ClaudeCodeHarnessDriver;
use molten_drivers::codex::CodexHarnessDriver;
use molten_drivers::gemini_api::GeminiApiClient;
use molten_drivers::peer::{PeerMcpBridgeCallback, PeerReasoningDriver, ReasoningFabricRegistry};
use molten_mcp::fabric::ExecutionFabricRegistry;
use molten_mcp::interceptor::{InterceptorChain, VaultSyscallInterceptor};
use molten_mcp::pool::{McpPoolManager, McpPoolManagerConfig};
use rand::RngCore;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::UnboundedReceiverStream;

use crate::auth::{MaybePeerIp, auth_router, authorize_request, is_loopback_ip};
use crate::control_mcp::{ControlMcpState, control_mcp_router};
use crate::engine::{
    BackendSlot, ClientAbort, HttpOutcome, MOLTEN_CLIENT_MCP_HEADER, TurnEngine, quota_windows,
};
use crate::fabric_api::{FabricApiState, fabric_router, plane_mcp_router};
use crate::state_api::{StateApiContext, state_api_router};

fn check_engine_auth(
    engine: &TurnEngine,
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
) -> Result<(), &'static str> {
    let verifier = engine.ssh_auth();
    let decision = authorize_request(verifier.as_deref(), &engine.cfg.key, headers, peer_ip);
    if decision.is_ok() {
        Ok(())
    } else {
        let reason = decision.denial_reason();
        if reason == "unauthorized" {
            Err("bad key")
        } else {
            Err(reason)
        }
    }
}

fn build_ssh_auth_verifier(cfg: &MoltenConfig, state_dir: &Path) -> Arc<SshAuthVerifier> {
    let enforce_ssh_always = !is_loopback_host(Some(&cfg.host)) || cfg.auth.require_ssh_auth;
    Arc::new(SshAuthVerifier::new(
        state_dir.to_path_buf(),
        cfg.auth.authorized_keys_file.clone(),
        cfg.auth.authorized_keys.clone(),
        cfg.auth.token_ttl_secs,
        enforce_ssh_always,
        cfg.key.clone(),
    ))
}

fn json_response(status: StatusCode, headers: Vec<(String, String)>, val: Value) -> Response {
    let bytes = serde_json::to_vec(&val).unwrap_or_else(|_| b"{}".to_vec());
    let mut builder = Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("content-length", bytes.len());
    for (k, v) in headers {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            builder = builder.header(hn, hv);
        }
    }
    builder.body(Body::from(bytes)).unwrap()
}

fn error_response(
    protocol: DownstreamProtocol,
    status: StatusCode,
    code: &str,
    message: &str,
    headers: Vec<(String, String)>,
) -> Response {
    json_response(
        status,
        headers,
        format_error_body(protocol, status.as_u16(), code, message),
    )
}

fn headers_to_btreemap(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (k, v) in headers {
        if let Ok(s) = v.to_str() {
            out.insert(k.as_str().to_ascii_lowercase(), s.to_string());
        }
    }
    out
}

fn random_rid() -> String {
    let mut b = [0u8; 4];
    rand::thread_rng().fill_bytes(&mut b);
    hex::encode(b)
}

async fn read_bounded_json(body: Body, max_bytes: usize) -> Result<Value, (StatusCode, String)> {
    match to_bytes(body, max_bytes).await {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes)
            .map_err(|e| (StatusCode::BAD_REQUEST, format!("bad JSON: {e}"))),
        Err(err) => {
            let msg = err.to_string();
            if msg.contains("length limit") {
                Err((
                    StatusCode::PAYLOAD_TOO_LARGE,
                    format!("request body too large (exceeds maxInboundBytes={max_bytes})"),
                ))
            } else {
                Err((StatusCode::BAD_REQUEST, format!("bad body: {msg}")))
            }
        }
    }
}

async fn handle_health(State(engine): State<Arc<TurnEngine>>) -> Response {
    json_response(StatusCode::OK, Vec::new(), engine.get_health_state())
}

async fn handle_root_status(State(engine): State<Arc<TurnEngine>>) -> Response {
    let mut body = engine.get_health_state();
    if let Some(object) = body.as_object_mut() {
        object.insert("ok".into(), json!(true));
        object.insert("service".into(), json!("molten"));
        object.insert("version".into(), json!(env!("CARGO_PKG_VERSION")));
        object.insert("zeroLlmKey".into(), json!(true));
        object.insert(
            "endpoints".into(),
            json!({
                "health": "/health",
                "models": "/v1/models",
                "openai": "/v1/chat/completions",
                "anthropic": "/v1/messages",
                "responses": "/v1/responses",
                "separatedPlane": "/p/:plane_id/v1",
                "planeSession": "/p/:plane_id/s/:session_id/v1",
                "sessionPlane": "/s/:session_id/p/:plane_id/v1",
                "planeMcp": "/v1/planes/:plane_id/mcp",
            }),
        );
    }
    json_response(StatusCode::OK, Vec::new(), body)
}

async fn handle_internal_hook(
    State(engine): State<Arc<TurnEngine>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    body: Body,
) -> Response {
    if !is_loopback_ip(addr.ip()) {
        return json_response(
            StatusCode::FORBIDDEN,
            Vec::new(),
            json!({ "error": "loopback only" }),
        );
    }
    let Ok(parsed) = read_bounded_json(body, 4 * 1024 * 1024).await else {
        return json_response(
            StatusCode::OK,
            Vec::new(),
            json!({ "decision": "deny", "reason": "hook could not read the tool call" }),
        );
    };
    let decision = hook_decision(&parsed);
    if decision.decision == "deny" {
        let tool = parsed
            .get("toolCall")
            .and_then(|tc| tc.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        engine.logger.record(json!({
            "rid": "-",
            "how": "hook_denied",
            "status": 403,
            "tool": tool,
        }));
    }
    json_response(
        StatusCode::OK,
        Vec::new(),
        serde_json::to_value(decision).unwrap_or_else(|_| json!({ "decision": "deny" })),
    )
}

async fn handle_internal_mcp(
    State(engine): State<Arc<TurnEngine>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !is_loopback_ip(addr.ip()) {
        return json_response(
            StatusCode::FORBIDDEN,
            Vec::new(),
            json!({ "error": "loopback only" }),
        );
    }
    let Some(pool) = &engine.mcp_pool else {
        return json_response(
            StatusCode::NOT_FOUND,
            Vec::new(),
            json!({ "error": "mcp disabled" }),
        );
    };
    let token = headers
        .get("x-bridge-mcp-token")
        .or_else(|| headers.get("x-molten-mcp-token"))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let parsed = match read_bounded_json(body, engine.cfg.max_inbound_bytes).await {
        Ok(v) => v,
        Err((StatusCode::PAYLOAD_TOO_LARGE, _)) => {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                vec![("connection".into(), "close".into())],
                json!({ "error": "request too large" }),
            );
        }
        Err(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                Vec::new(),
                json!({ "error": "bad json" }),
            );
        }
    };
    let (status, out) = pool.handle_mcp_request(token, parsed).await;
    json_response(status, Vec::new(), out)
}

fn model_owned_by(engine: &TurnEngine, backend_id: Option<&str>, model_id: &str) -> &'static str {
    if model_id.starts_with("claude") {
        "anthropic"
    } else if backend_id == Some("dsh") || model_id.starts_with("deepseek") {
        "deepseek"
    } else if backend_id == Some("codex")
        || model_id.starts_with("gpt")
        || model_id.starts_with("codex")
    {
        "openai"
    } else if backend_id == Some("qoder") || engine.cfg.is_qoder_upstream() {
        "qoder"
    } else {
        "google"
    }
}

fn collect_model_items(engine: &TurnEngine) -> Vec<Value> {
    let mut seen = HashSet::new();
    let mut base: Vec<(String, &'static str)> = Vec::new();
    if !engine.backends.is_empty() {
        for (backend_id, list) in engine.get_models_by_backend() {
            for m in base_models(&list) {
                if !seen.insert(m.id.clone()) {
                    continue;
                }
                let owner = model_owned_by(engine, Some(backend_id.as_str()), &m.id);
                base.push((m.id, owner));
            }
        }
    } else {
        for m in engine.get_models() {
            if !seen.insert(m.id.clone()) {
                continue;
            }
            let owner = model_owned_by(engine, None, &m.id);
            base.push((m.id, owner));
        }
    }
    let mut items: Vec<Value> = base
        .iter()
        .map(|(model_id, owner)| {
            json!({
                "id": model_id,
                "object": "model",
                "owned_by": owner,
                "created": 0,
            })
        })
        .collect();
    let plane_ids = engine.known_execution_plane_ids();
    for (model_id, owner) in &base {
        if model_id.contains('@') {
            continue;
        }
        for plane_id in &plane_ids {
            let composite = format!("{model_id}@{plane_id}");
            if !seen.insert(composite.clone()) {
                continue;
            }
            items.push(json!({
                "id": composite,
                "object": "model",
                "owned_by": owner,
                "created": 0,
            }));
        }
    }
    items
}

async fn handle_models(
    State(engine): State<Arc<TurnEngine>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    headers: HeaderMap,
) -> Response {
    if engine.is_shutting_down() {
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            "molten is restarting; retry the request",
            vec![
                ("retry-after".into(), "3".into()),
                ("connection".into(), "close".into()),
            ],
        );
    }
    if let Err(msg) = check_engine_auth(&engine, &headers, peer_ip) {
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::UNAUTHORIZED,
            "invalid_request_error",
            msg,
            Vec::new(),
        );
    }
    let t0 = now_ms();
    let refreshed = engine.refresh_models().await;
    let data = collect_model_items(&engine);

    if let Err(err) = &refreshed
        && data.is_empty()
    {
        engine.logger.record(json!({
            "rid": "-",
            "how": "models",
            "status": 502,
            "ms": now_ms() - t0,
            "err": err,
        }));
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::BAD_GATEWAY,
            "api_error",
            &format!("model list refresh failed: {err}"),
            Vec::new(),
        );
    }

    let mut log_obj = json!({
        "rid": "-",
        "how": "models",
        "status": 200,
        "ms": now_ms() - t0,
        "models": data.len(),
    });
    if let Err(err) = refreshed {
        log_obj["stale"] = json!(true);
        log_obj["err"] = json!(err);
    }
    engine.logger.record(log_obj);
    json_response(
        StatusCode::OK,
        Vec::new(),
        json!({ "object": "list", "data": data }),
    )
}

async fn handle_quota(
    State(engine): State<Arc<TurnEngine>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if let Err(msg) = check_engine_auth(&engine, &headers, peer_ip) {
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::UNAUTHORIZED,
            "invalid_request_error",
            msg,
            Vec::new(),
        );
    }
    let backend_filter = params
        .get("backend")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    let model_filter = params
        .get("model")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    let mut targets: Vec<Arc<BackendSlot>> = Vec::new();
    if let Some(bid) = backend_filter {
        targets.extend(engine.backends.iter().filter(|b| b.id == bid).cloned());
    } else if let Some(m) = model_filter {
        if let Some((slot, _)) = engine.resolve_backend_model(m, None) {
            targets.push(slot);
        }
    } else {
        targets.extend(engine.backends.iter().cloned());
    }
    if targets.is_empty() {
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            "no matching stateful harness subscription backend behind this server",
            Vec::new(),
        );
    }

    let target_ids: Vec<String> = targets.iter().map(|s| s.id.clone()).collect();
    let t0 = now_ms();
    let results = futures_util::future::join_all(targets.iter().map(|slot| {
        let slot = slot.clone();
        async move {
            let res = slot.driver.query_quota().await;
            (slot, res)
        }
    }))
    .await;
    let mut merged = serde_json::Map::new();
    let mut errors: Vec<String> = Vec::new();
    for (slot, res) in results {
        match res {
            Ok(raw) => {
                let win = quota_windows(&raw);
                if let Some(obj) = win.as_object() {
                    for (k, v) in obj {
                        let key = if merged.contains_key(k) {
                            format!("{}_{}", slot.id, k)
                        } else {
                            k.clone()
                        };
                        merged.insert(key, v.clone());
                    }
                }
            }
            Err(e) => {
                let why = e.to_string().lines().next().unwrap_or("failed").to_string();
                errors.push(format!("{}: {why}", slot.id));
            }
        }
    }

    let resp_headers = if targets.len() == 1 {
        let models = targets[0].get_models();
        let mut ids: Vec<String> = models.iter().map(|m| m.id.clone()).collect();
        for m in base_models(&models) {
            ids.push(m.id);
        }
        ids.sort();
        ids.dedup();
        vec![("x-molten-models".to_string(), ids.join(","))]
    } else {
        Vec::new()
    };

    if merged.is_empty() && !errors.is_empty() {
        let detail = errors.join("; ");
        engine.logger.record(json!({
            "rid": "-",
            "how": "quota",
            "status": 502,
            "ms": now_ms() - t0,
            "backends": target_ids,
            "err": detail,
        }));
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::BAD_GATEWAY,
            "api_error",
            &format!("quota query failed: {detail}"),
            Vec::new(),
        );
    }

    let mut log_obj = json!({
        "rid": "-",
        "how": "quota",
        "status": 200,
        "ms": now_ms() - t0,
        "backends": target_ids,
    });
    if !errors.is_empty() {
        log_obj["partial_errors"] = json!(errors);
    }
    engine.logger.record(log_obj);
    json_response(StatusCode::OK, resp_headers, Value::Object(merged))
}

async fn handle_count_tokens(
    State(engine): State<Arc<TurnEngine>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if let Err(msg) = check_engine_auth(&engine, &headers, peer_ip) {
        return error_response(
            DownstreamProtocol::AnthropicMessages,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            msg,
            Vec::new(),
        );
    }
    let raw = match read_bounded_json(body, engine.cfg.max_inbound_bytes).await {
        Ok(v) => v,
        Err((st, msg)) => {
            return error_response(
                DownstreamProtocol::AnthropicMessages,
                st,
                "invalid_request_error",
                &msg,
                Vec::new(),
            );
        }
    };
    let canonical = match normalize_inbound_request(DownstreamProtocol::AnthropicMessages, raw) {
        Ok(v) => v,
        Err(msg) => {
            return error_response(
                DownstreamProtocol::AnthropicMessages,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &msg,
                Vec::new(),
            );
        }
    };
    let tokens = estimate_window_tokens(&canonical).max(1);
    json_response(
        StatusCode::OK,
        Vec::new(),
        json!({ "input_tokens": tokens }),
    )
}

async fn handle_protocol_turn(
    engine: Arc<TurnEngine>,
    protocol: DownstreamProtocol,
    MaybePeerIp(peer_ip): MaybePeerIp,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if engine.is_shutting_down() {
        return error_response(
            protocol,
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            "molten is restarting; retry the request",
            vec![
                ("retry-after".into(), "3".into()),
                ("connection".into(), "close".into()),
            ],
        );
    }
    if let Err(msg) = check_engine_auth(&engine, &headers, peer_ip) {
        return error_response(
            protocol,
            StatusCode::UNAUTHORIZED,
            "invalid_request_error",
            msg,
            Vec::new(),
        );
    }

    let rid = random_rid();
    let t0 = now_ms();
    let raw_json = match read_bounded_json(body, engine.cfg.max_inbound_bytes).await {
        Ok(v) => v,
        Err((StatusCode::PAYLOAD_TOO_LARGE, msg)) => {
            engine.logger.record(json!({
                "rid": rid,
                "status": 413,
                "ms": now_ms() - t0,
                "limit": engine.cfg.max_inbound_bytes,
                "err": "request too large",
            }));
            return error_response(
                protocol,
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_request_error",
                &msg,
                vec![("connection".into(), "close".into())],
            );
        }
        Err((_, msg)) => {
            engine.logger.record(json!({
                "rid": rid,
                "status": 400,
                "ms": now_ms() - t0,
                "err": msg,
            }));
            return error_response(
                protocol,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &msg,
                Vec::new(),
            );
        }
    };

    let canonical = match normalize_inbound_request(protocol, raw_json) {
        Ok(c) => c,
        Err(msg) => {
            engine.logger.record(json!({
                "rid": rid,
                "status": 400,
                "ms": now_ms() - t0,
                "err": msg,
            }));
            return error_response(
                protocol,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &msg,
                Vec::new(),
            );
        }
    };

    let client_abort = ClientAbort::new();
    struct RequestAbortGuard {
        abort: Arc<ClientAbort>,
        armed: bool,
    }
    impl RequestAbortGuard {
        fn disarm(&mut self) {
            self.armed = false;
        }
    }
    impl Drop for RequestAbortGuard {
        fn drop(&mut self) {
            if self.armed {
                self.abort.abort();
            }
        }
    }
    let mut guard = RequestAbortGuard {
        abort: client_abort.clone(),
        armed: true,
    };

    let hmap = headers_to_btreemap(&headers);
    let (outcome, meta_headers) = engine
        .handle_inference_request_with_headers(
            protocol,
            method.as_str(),
            uri.path(),
            hmap,
            canonical,
            rid,
            client_abort.clone(),
        )
        .await;

    guard.disarm();
    match outcome {
        HttpOutcome::Json {
            status,
            headers: mut extra_h,
            body,
        } => {
            for (name, value) in &meta_headers {
                if !extra_h
                    .iter()
                    .any(|(existing, _)| existing.eq_ignore_ascii_case(name))
                {
                    extra_h.push((name.clone(), value.clone()));
                }
            }
            json_response(status, extra_h, body)
        }
        HttpOutcome::Sse { rx } => {
            let raw_stream = UnboundedReceiverStream::new(rx);
            let guarded_stream = futures_util::stream::unfold(
                (
                    raw_stream,
                    RequestAbortGuard {
                        abort: client_abort,
                        armed: true,
                    },
                ),
                |(mut s, mut g)| async move {
                    match s.next().await {
                        Some(chunk) => Some((Ok::<Bytes, Infallible>(Bytes::from(chunk)), (s, g))),
                        None => {
                            g.disarm();
                            None
                        }
                    }
                },
            );
            let mut builder = Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/event-stream")
                .header("cache-control", "no-cache")
                .header("connection", "keep-alive");
            for (name, value) in &meta_headers {
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(name.as_bytes()),
                    HeaderValue::from_str(value),
                ) {
                    builder = builder.header(hn, hv);
                }
            }
            builder.body(Body::from_stream(guarded_stream)).unwrap()
        }
    }
}

async fn handle_session_protocol_turn(
    engine: Arc<TurnEngine>,
    protocol: DownstreamProtocol,
    session_selector: String,
    peer: MaybePeerIp,
    method: Method,
    uri: Uri,
    mut headers: HeaderMap,
    body: Body,
) -> Response {
    if engine.is_shutting_down() {
        return error_response(
            protocol,
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            "molten is restarting; retry the request",
            vec![
                ("retry-after".into(), "3".into()),
                ("connection".into(), "close".into()),
            ],
        );
    }
    if let Err(msg) = check_engine_auth(&engine, &headers, peer.0) {
        return error_response(
            protocol,
            StatusCode::UNAUTHORIZED,
            "invalid_request_error",
            msg,
            Vec::new(),
        );
    }
    let has_explicit_header = headers
        .get(MOLTEN_SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| !v.trim().is_empty());
    if !has_explicit_header {
        let trimmed = session_selector.trim();
        if trimmed.is_empty() {
            return error_response(
                protocol,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "empty session selector",
                Vec::new(),
            );
        }
        let Ok(header_val) = HeaderValue::from_str(trimmed) else {
            return error_response(
                protocol,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid session selector",
                Vec::new(),
            );
        };
        headers.insert(HeaderName::from_static(MOLTEN_SESSION_HEADER), header_val);
    }
    handle_protocol_turn(engine, protocol, peer, method, uri, headers, body).await
}

fn plane_is_registered(engine: &TurnEngine, plane_id: &str) -> bool {
    engine
        .cfg
        .execution_planes
        .iter()
        .any(|spec| spec.id.as_str() == plane_id)
        || engine
            .plane_bindings()
            .templates()
            .iter()
            .any(|spec| spec.id.as_str() == plane_id)
        || engine
            .cfg
            .plane_endpoints
            .iter()
            .any(|endpoint| endpoint.plane_id.as_str() == plane_id)
        || engine
            .mcp_pool
            .as_ref()
            .and_then(|pool| pool.execution_fabric())
            .is_some_and(|fabric| fabric.has_fabric_target(plane_id))
}

async fn handle_plane_protocol_turn(
    engine: Arc<TurnEngine>,
    protocol: DownstreamProtocol,
    plane_selector: String,
    peer: MaybePeerIp,
    method: Method,
    uri: Uri,
    mut headers: HeaderMap,
    body: Body,
) -> Response {
    if engine.is_shutting_down() {
        return error_response(
            protocol,
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            "molten is restarting; retry the request",
            vec![
                ("retry-after".into(), "3".into()),
                ("connection".into(), "close".into()),
            ],
        );
    }
    if let Err(msg) = check_engine_auth(&engine, &headers, peer.0) {
        return error_response(
            protocol,
            StatusCode::UNAUTHORIZED,
            "invalid_request_error",
            msg,
            Vec::new(),
        );
    }
    let trimmed = plane_selector.trim();
    if trimmed.is_empty() || !is_valid_plane_id(trimmed) {
        return error_response(
            protocol,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid execution plane id",
            Vec::new(),
        );
    }
    headers.insert(
        HeaderName::from_static(MOLTEN_CLIENT_MCP_HEADER),
        HeaderValue::from_static("true"),
    );
    if plane_is_registered(&engine, trimmed) {
        let Ok(plane_value) = HeaderValue::from_str(trimmed) else {
            return error_response(
                protocol,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid execution plane id",
                Vec::new(),
            );
        };
        headers.remove(MOLTEN_PLANES_JSON_HEADER);
        headers.insert(HeaderName::from_static(MOLTEN_PLANES_HEADER), plane_value);
    } else {
        let inline = json!([{
            "id": trimmed,
            "params": { (MOLTEN_CLIENT_MCP_PARAM_KEY): true }
        }])
        .to_string();
        let Ok(inline_value) = HeaderValue::from_str(&inline) else {
            return error_response(
                protocol,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid execution plane id",
                Vec::new(),
            );
        };
        headers.remove(MOLTEN_PLANES_HEADER);
        headers.insert(
            HeaderName::from_static(MOLTEN_PLANES_JSON_HEADER),
            inline_value,
        );
    }
    handle_protocol_turn(engine, protocol, peer, method, uri, headers, body).await
}

async fn handle_plane_count_tokens(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath(plane_id): AxumPath<String>,
    peer: MaybePeerIp,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !is_valid_plane_id(plane_id.trim()) {
        return error_response(
            DownstreamProtocol::AnthropicMessages,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid execution plane id",
            Vec::new(),
        );
    }
    handle_count_tokens(State(engine), peer, headers, body).await
}

async fn handle_plane_models(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath(plane_id): AxumPath<String>,
    peer: MaybePeerIp,
    headers: HeaderMap,
) -> Response {
    if !is_valid_plane_id(plane_id.trim()) {
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid execution plane id",
            Vec::new(),
        );
    }
    handle_models(State(engine), peer, headers).await
}

fn inject_plane_session_header(
    protocol: DownstreamProtocol,
    session_selector: &str,
    headers: &mut HeaderMap,
) -> Option<Response> {
    let trimmed = session_selector.trim();
    if trimmed.is_empty() {
        return Some(error_response(
            protocol,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "empty session selector",
            Vec::new(),
        ));
    }
    let Ok(header_value) = HeaderValue::from_str(trimmed) else {
        return Some(error_response(
            protocol,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid session selector",
            Vec::new(),
        ));
    };
    let has_explicit_header = headers
        .get(MOLTEN_SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| !v.trim().is_empty());
    if !has_explicit_header {
        headers.insert(HeaderName::from_static(MOLTEN_SESSION_HEADER), header_value);
    }
    None
}

async fn handle_plane_session_protocol_turn(
    engine: Arc<TurnEngine>,
    protocol: DownstreamProtocol,
    plane_selector: String,
    session_selector: String,
    peer: MaybePeerIp,
    method: Method,
    uri: Uri,
    mut headers: HeaderMap,
    body: Body,
) -> Response {
    if let Some(resp) = inject_plane_session_header(protocol, &session_selector, &mut headers) {
        return resp;
    }
    handle_plane_protocol_turn(
        engine,
        protocol,
        plane_selector,
        peer,
        method,
        uri,
        headers,
        body,
    )
    .await
}

async fn handle_plane_then_session_chat(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((plane_id, session_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_plane_session_protocol_turn(
        engine,
        DownstreamProtocol::OpenAiChat,
        plane_id,
        session_id,
        peer,
        method,
        uri,
        headers,
        body,
    )
    .await
}

async fn handle_plane_then_session_responses(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((plane_id, session_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_plane_session_protocol_turn(
        engine,
        DownstreamProtocol::OpenAiResponses,
        plane_id,
        session_id,
        peer,
        method,
        uri,
        headers,
        body,
    )
    .await
}

async fn handle_plane_then_session_messages(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((plane_id, session_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_plane_session_protocol_turn(
        engine,
        DownstreamProtocol::AnthropicMessages,
        plane_id,
        session_id,
        peer,
        method,
        uri,
        headers,
        body,
    )
    .await
}

async fn handle_session_then_plane_chat(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((session_id, plane_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_plane_session_protocol_turn(
        engine,
        DownstreamProtocol::OpenAiChat,
        plane_id,
        session_id,
        peer,
        method,
        uri,
        headers,
        body,
    )
    .await
}

async fn handle_session_then_plane_responses(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((session_id, plane_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_plane_session_protocol_turn(
        engine,
        DownstreamProtocol::OpenAiResponses,
        plane_id,
        session_id,
        peer,
        method,
        uri,
        headers,
        body,
    )
    .await
}

async fn handle_session_then_plane_messages(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((session_id, plane_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_plane_session_protocol_turn(
        engine,
        DownstreamProtocol::AnthropicMessages,
        plane_id,
        session_id,
        peer,
        method,
        uri,
        headers,
        body,
    )
    .await
}

async fn handle_plane_then_session_count_tokens(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((plane_id, session_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    mut headers: HeaderMap,
    body: Body,
) -> Response {
    if let Some(resp) = inject_plane_session_header(
        DownstreamProtocol::AnthropicMessages,
        &session_id,
        &mut headers,
    ) {
        return resp;
    }
    handle_plane_count_tokens(State(engine), AxumPath(plane_id), peer, headers, body).await
}

async fn handle_session_then_plane_count_tokens(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((session_id, plane_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_plane_then_session_count_tokens(
        State(engine),
        AxumPath((plane_id, session_id)),
        peer,
        headers,
        body,
    )
    .await
}

async fn handle_plane_then_session_models(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((plane_id, session_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    mut headers: HeaderMap,
) -> Response {
    if let Some(resp) =
        inject_plane_session_header(DownstreamProtocol::OpenAiChat, &session_id, &mut headers)
    {
        return resp;
    }
    handle_plane_models(State(engine), AxumPath(plane_id), peer, headers).await
}

async fn handle_session_then_plane_models(
    State(engine): State<Arc<TurnEngine>>,
    AxumPath((session_id, plane_id)): AxumPath<(String, String)>,
    peer: MaybePeerIp,
    headers: HeaderMap,
) -> Response {
    handle_plane_then_session_models(
        State(engine),
        AxumPath((plane_id, session_id)),
        peer,
        headers,
    )
    .await
}

fn assemble_router(
    engine: Arc<TurnEngine>,
    execution_fabric: Arc<ExecutionFabricRegistry>,
    ssh_auth: Arc<SshAuthVerifier>,
) -> Router {
    engine.set_ssh_auth(ssh_auth.clone());
    let bindings = engine.plane_bindings();
    let vault = engine
        .vault_store()
        .unwrap_or_else(|| Arc::new(SessionVaultStore::new()));
    let engine_for_models = engine.clone();
    let models_provider: Arc<dyn Fn() -> Vec<Value> + Send + Sync> =
        Arc::new(move || collect_model_items(&engine_for_models));

    let mut control_builder = ControlMcpState::from_config(
        &engine.cfg,
        bindings.clone(),
        engine.book.clone(),
        vault,
        engine.clone(),
    )
    .with_state_dir(engine.dir.clone())
    .with_execution_fabric(execution_fabric.clone())
    .with_context_store(engine.context_store.clone())
    .with_models_provider(models_provider.clone())
    .with_ssh_auth(ssh_auth.clone());
    if let Some(pool) = &engine.mcp_pool {
        control_builder = control_builder.with_mcp_pool(pool.clone());
    }
    let control = Arc::new(control_builder);

    let engine_for_del = engine.clone();
    let state_ctx = Arc::new(StateApiContext {
        key: engine.cfg.key.clone(),
        ssh_auth: Some(ssh_auth.clone()),
        static_planes: engine.cfg.execution_planes.clone(),
        static_workspaces: engine.cfg.normalized_workspace_planes(),
        static_default_plane: engine.cfg.normalized_default_plane(),
        state_dir: engine.dir.clone(),
        book: engine.book.clone(),
        bindings,
        context_store: engine.context_store.clone(),
        execution_fabric,
        mcp_pool: engine.mcp_pool.clone(),
        inspector: engine.clone(),
        models_provider,
        on_session_delete: Some(Arc::new(move |sid| {
            engine_for_del.delete_session_runtime(sid);
        })),
    });

    let limit = engine.cfg.max_inbound_bytes + 1024;
    let base = Router::new()
        .route("/", get(handle_root_status))
        .route("/health", get(handle_health))
        .route("/internal/hook", post(handle_internal_hook))
        .route("/internal/mcp", post(handle_internal_mcp))
        .route("/v1/models", get(handle_models))
        .route("/models", get(handle_models))
        .route("/v1/quota", get(handle_quota))
        .route("/v1/messages/count_tokens", post(handle_count_tokens))
        .route(
            "/v1/chat/completions",
            post(
                |State(e): State<Arc<TurnEngine>>, peer: MaybePeerIp, m, u, h, b| {
                    handle_protocol_turn(e, DownstreamProtocol::OpenAiChat, peer, m, u, h, b)
                },
            ),
        )
        .route(
            "/chat/completions",
            post(
                |State(e): State<Arc<TurnEngine>>, peer: MaybePeerIp, m, u, h, b| {
                    handle_protocol_turn(e, DownstreamProtocol::OpenAiChat, peer, m, u, h, b)
                },
            ),
        )
        .route(
            "/v1/responses",
            post(
                |State(e): State<Arc<TurnEngine>>, peer: MaybePeerIp, m, u, h, b| {
                    handle_protocol_turn(e, DownstreamProtocol::OpenAiResponses, peer, m, u, h, b)
                },
            ),
        )
        .route(
            "/responses",
            post(
                |State(e): State<Arc<TurnEngine>>, peer: MaybePeerIp, m, u, h, b| {
                    handle_protocol_turn(e, DownstreamProtocol::OpenAiResponses, peer, m, u, h, b)
                },
            ),
        )
        .route(
            "/v1/messages",
            post(
                |State(e): State<Arc<TurnEngine>>, peer: MaybePeerIp, m, u, h, b| {
                    handle_protocol_turn(e, DownstreamProtocol::AnthropicMessages, peer, m, u, h, b)
                },
            ),
        )
        .route(
            "/messages",
            post(
                |State(e): State<Arc<TurnEngine>>, peer: MaybePeerIp, m, u, h, b| {
                    handle_protocol_turn(e, DownstreamProtocol::AnthropicMessages, peer, m, u, h, b)
                },
            ),
        )
        .route(
            "/s/:session_id/v1/chat/completions",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(sid): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_session_protocol_turn(
                        e,
                        DownstreamProtocol::OpenAiChat,
                        sid,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/s/:session_id/chat/completions",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(sid): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_session_protocol_turn(
                        e,
                        DownstreamProtocol::OpenAiChat,
                        sid,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/s/:session_id/v1/responses",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(sid): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_session_protocol_turn(
                        e,
                        DownstreamProtocol::OpenAiResponses,
                        sid,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/s/:session_id/responses",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(sid): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_session_protocol_turn(
                        e,
                        DownstreamProtocol::OpenAiResponses,
                        sid,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/s/:session_id/v1/messages",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(sid): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_session_protocol_turn(
                        e,
                        DownstreamProtocol::AnthropicMessages,
                        sid,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/s/:session_id/messages",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(sid): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_session_protocol_turn(
                        e,
                        DownstreamProtocol::AnthropicMessages,
                        sid,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/s/:session_id/v1/messages/count_tokens",
            post(handle_count_tokens),
        )
        .route("/s/:session_id/v1/models", get(handle_models))
        .route("/s/:session_id/models", get(handle_models))
        .route(
            "/p/:plane_id/v1/chat/completions",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(plane_id): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_plane_protocol_turn(
                        e,
                        DownstreamProtocol::OpenAiChat,
                        plane_id,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/p/:plane_id/chat/completions",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(plane_id): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_plane_protocol_turn(
                        e,
                        DownstreamProtocol::OpenAiChat,
                        plane_id,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/p/:plane_id/v1/responses",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(plane_id): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_plane_protocol_turn(
                        e,
                        DownstreamProtocol::OpenAiResponses,
                        plane_id,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/p/:plane_id/responses",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(plane_id): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_plane_protocol_turn(
                        e,
                        DownstreamProtocol::OpenAiResponses,
                        plane_id,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/p/:plane_id/v1/messages",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(plane_id): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_plane_protocol_turn(
                        e,
                        DownstreamProtocol::AnthropicMessages,
                        plane_id,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/p/:plane_id/messages",
            post(
                |State(e): State<Arc<TurnEngine>>,
                 AxumPath(plane_id): AxumPath<String>,
                 peer: MaybePeerIp,
                 m,
                 u,
                 h,
                 b| {
                    handle_plane_protocol_turn(
                        e,
                        DownstreamProtocol::AnthropicMessages,
                        plane_id,
                        peer,
                        m,
                        u,
                        h,
                        b,
                    )
                },
            ),
        )
        .route(
            "/p/:plane_id/v1/messages/count_tokens",
            post(handle_plane_count_tokens),
        )
        .route("/p/:plane_id/v1/models", get(handle_plane_models))
        .route("/p/:plane_id/models", get(handle_plane_models))
        .route(
            "/p/:plane_id/s/:session_id/v1/chat/completions",
            post(handle_plane_then_session_chat),
        )
        .route(
            "/p/:plane_id/s/:session_id/chat/completions",
            post(handle_plane_then_session_chat),
        )
        .route(
            "/p/:plane_id/s/:session_id/v1/responses",
            post(handle_plane_then_session_responses),
        )
        .route(
            "/p/:plane_id/s/:session_id/responses",
            post(handle_plane_then_session_responses),
        )
        .route(
            "/p/:plane_id/s/:session_id/v1/messages",
            post(handle_plane_then_session_messages),
        )
        .route(
            "/p/:plane_id/s/:session_id/messages",
            post(handle_plane_then_session_messages),
        )
        .route(
            "/p/:plane_id/s/:session_id/v1/messages/count_tokens",
            post(handle_plane_then_session_count_tokens),
        )
        .route(
            "/p/:plane_id/s/:session_id/v1/models",
            get(handle_plane_then_session_models),
        )
        .route(
            "/p/:plane_id/s/:session_id/models",
            get(handle_plane_then_session_models),
        )
        .route(
            "/s/:session_id/p/:plane_id/v1/chat/completions",
            post(handle_session_then_plane_chat),
        )
        .route(
            "/s/:session_id/p/:plane_id/chat/completions",
            post(handle_session_then_plane_chat),
        )
        .route(
            "/s/:session_id/p/:plane_id/v1/responses",
            post(handle_session_then_plane_responses),
        )
        .route(
            "/s/:session_id/p/:plane_id/responses",
            post(handle_session_then_plane_responses),
        )
        .route(
            "/s/:session_id/p/:plane_id/v1/messages",
            post(handle_session_then_plane_messages),
        )
        .route(
            "/s/:session_id/p/:plane_id/messages",
            post(handle_session_then_plane_messages),
        )
        .route(
            "/s/:session_id/p/:plane_id/v1/messages/count_tokens",
            post(handle_session_then_plane_count_tokens),
        )
        .route(
            "/s/:session_id/p/:plane_id/v1/models",
            get(handle_session_then_plane_models),
        )
        .route(
            "/s/:session_id/p/:plane_id/models",
            get(handle_session_then_plane_models),
        )
        .layer(DefaultBodyLimit::max(limit))
        .with_state(engine);

    base.merge(auth_router(ssh_auth))
        .merge(control_mcp_router(control))
        .merge(state_api_router(state_ctx))
}

pub fn build_router(engine: Arc<TurnEngine>) -> Router {
    let ssh_auth = build_ssh_auth_verifier(&engine.cfg, &engine.dir);
    let execution_fabric = engine
        .mcp_pool
        .as_ref()
        .and_then(|pool| pool.execution_fabric())
        .unwrap_or_else(|| Arc::new(ExecutionFabricRegistry::new()));
    execution_fabric
        .set_ssh_auth_defaults(engine.cfg.auth.ssh_key.clone(), Some(engine.dir.clone()));
    if !engine.cfg.plane_endpoints.is_empty() {
        execution_fabric.set_endpoints(engine.cfg.plane_endpoints.clone());
    }
    if let Some(pool) = &engine.mcp_pool {
        pool.set_execution_fabric(execution_fabric.clone());
    }
    let fabric_state = Arc::new(FabricApiState {
        key: engine.cfg.key.clone(),
        ssh_auth: Some(ssh_auth.clone()),
        features: engine.cfg.features,
        execution_fabric: execution_fabric.clone(),
        reasoning_fabric: Arc::new(ReasoningFabricRegistry::new()),
        mcp_pool: engine.mcp_pool.clone(),
        local_driver: engine.driver.clone(),
        local_exe_path: None,
        state_dir: engine.dir.clone(),
    });
    let vault = engine.vault_store();
    assemble_router(engine, execution_fabric, ssh_auth)
        .merge(fabric_router(fabric_state.clone()))
        .merge(plane_mcp_router(fabric_state, vault))
}

pub struct RunningServer {
    pub addr: SocketAddr,
    pub engine: Arc<TurnEngine>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
    sweep_join: Option<tokio::task::JoinHandle<()>>,
}

impl RunningServer {
    pub async fn stop(&mut self) {
        if let Some(sj) = self.sweep_join.take() {
            sj.abort();
        }
        self.engine.shutdown("SIGTERM").await;
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(j) = self.join.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), j).await;
        }
    }
}

fn instantiate_dsh_driver(
    cfg: &MoltenConfig,
    state_dir: &Path,
    port: u16,
    exe_path: &Path,
    extra_driver_env: HashMap<String, String>,
    mcp_pool: &Option<Arc<McpPoolManager>>,
) -> anyhow::Result<Arc<dyn ReasoningDriver>> {
    let patch_path = write_dsh_patch_file(state_dir, &cfg.dsh)?;
    let cwd = if cfg.dsh.mcp_only {
        let ws = prepare_mcp_only_workspace(state_dir, port, exe_path)?;
        ws.workspace_dir
    } else {
        cfg.dsh
            .cwd
            .as_deref()
            .map(PathBuf::from)
            .unwrap_or_else(home_dir)
    };
    let pool_for_close = mcp_pool.clone();
    let dsh_driver = AcpHarnessDriver::new_dsh(
        cfg,
        &cfg.dsh,
        Some(patch_path),
        cwd,
        extra_driver_env,
        Some(Arc::new(move || {
            if let Some(p) = &pool_for_close {
                p.reset_backend_state("dsh");
            }
        })),
    );
    Ok(Arc::new(dsh_driver))
}

pub fn instantiate_configured_local_driver(
    cfg: &MoltenConfig,
    kind: UpstreamKind,
    state_dir: &Path,
    port: u16,
    exe_path: &Path,
    extra_driver_env: HashMap<String, String>,
    mcp_pool: &Option<Arc<McpPoolManager>>,
) -> anyhow::Result<Option<Arc<dyn ReasoningDriver>>> {
    instantiate_configured_local_driver_for_upstream(
        cfg,
        kind,
        &cfg.upstream,
        state_dir,
        port,
        exe_path,
        extra_driver_env,
        mcp_pool,
    )
}

#[allow(clippy::too_many_arguments)]
fn instantiate_configured_local_driver_for_upstream(
    cfg: &MoltenConfig,
    kind: UpstreamKind,
    upstream_raw: &str,
    state_dir: &Path,
    port: u16,
    exe_path: &Path,
    extra_driver_env: HashMap<String, String>,
    mcp_pool: &Option<Arc<McpPoolManager>>,
) -> anyhow::Result<Option<Arc<dyn ReasoningDriver>>> {
    match kind {
        UpstreamKind::Acp => {
            let cwd = if cfg.acp.mcp_only {
                let ws = prepare_mcp_only_workspace(state_dir, port, exe_path)?;
                ws.workspace_dir
            } else {
                cfg.acp
                    .cwd
                    .as_deref()
                    .map(PathBuf::from)
                    .unwrap_or_else(home_dir)
            };
            let pool_for_close = mcp_pool.clone();
            let acp_driver = AcpHarnessDriver::new(
                cfg,
                &cfg.acp,
                cwd,
                extra_driver_env,
                Some(Arc::new(move || {
                    if let Some(p) = &pool_for_close {
                        p.reset_backend_state("acp");
                    }
                })),
            );
            Ok(Some(Arc::new(acp_driver)))
        }
        UpstreamKind::Dsh => Ok(Some(instantiate_dsh_driver(
            cfg,
            state_dir,
            port,
            exe_path,
            extra_driver_env,
            mcp_pool,
        )?)),
        UpstreamKind::ClaudeCode => {
            let stream_cfg = cfg.effective_stream_cli_config(upstream_raw);
            let cwd = stream_cfg
                .cwd
                .as_deref()
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    let ws = state_dir.join("workspace");
                    let _ = ensure_dir_0700(&ws);
                    ws
                });
            let claude_driver = if stream_cfg.is_qoder_profile(upstream_raw) {
                ClaudeCodeHarnessDriver::with_qoder(
                    cfg,
                    stream_cfg,
                    state_dir.to_path_buf(),
                    cwd,
                    extra_driver_env,
                )
            } else {
                ClaudeCodeHarnessDriver::new(
                    cfg,
                    stream_cfg,
                    state_dir.to_path_buf(),
                    cwd,
                    extra_driver_env,
                )
            };
            Ok(Some(Arc::new(claude_driver)))
        }
        UpstreamKind::Codex => {
            let cwd = cfg
                .codex
                .cwd
                .as_deref()
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    let ws = state_dir.join("workspace");
                    let _ = ensure_dir_0700(&ws);
                    ws
                });
            let codex_driver = CodexHarnessDriver::new(
                cfg,
                &cfg.codex,
                state_dir.to_path_buf(),
                cwd,
                extra_driver_env,
            );
            Ok(Some(Arc::new(codex_driver)))
        }
        UpstreamKind::GeminiApi => Ok(None),
    }
}

pub async fn start_server(
    mut cfg: MoltenConfig,
    state_dir: PathBuf,
    exe_path: PathBuf,
    extra_driver_env: HashMap<String, String>,
) -> anyhow::Result<(RunningServer, Vec<String>)> {
    let mut warnings = cfg.validate().map_err(|e| anyhow::anyhow!(e))?;
    ensure_dir_0700(&state_dir)?;
    let ssh_auth = build_ssh_auth_verifier(&cfg, &state_dir);
    if ssh_auth.enforce_ssh_always() && ssh_auth.list_authorized_keys().is_empty() {
        warnings.push(format!(
            "non-local SSH auth is enforced, but no authorized SSH keys were found in {} (register keys with `molten auth add-key <pubkey>`)",
            ssh_auth.authorized_keys_path().display()
        ));
    }

    let listener = TcpListener::bind(format!("{}:{}", cfg.host, cfg.port)).await?;
    let local_addr = listener.local_addr()?;
    cfg.port = local_addr.port();

    let logger = Arc::new(RequestLogger::new(&state_dir));
    let task_ledger = Arc::new(TaskLedger::new(&state_dir));
    let book = Arc::new(BranchBook::new(&state_dir));
    let context_store = Arc::new(ContextStore::new(
        &state_dir,
        cfg.acp.context_orphan_hours.map(|h| h * 3_600_000),
        cfg.acp.context_max_dirs,
        cfg.acp.context_max_bytes,
    ));
    let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &state_dir));
    let features = cfg.features;
    let plane_bindings = Arc::new(SessionPlaneBindings::new(&state_dir));
    let vault_store = features
        .vault_redaction
        .then(|| Arc::new(SessionVaultStore::new()));
    let interceptor_chain = match (&vault_store, features.syscall_interceptors) {
        (Some(vault), true) => Some(Arc::new(
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault.clone()))),
        )),
        _ => None,
    };

    let upstream_kind = cfg.upstream_kind();
    let use_explicit_slots = !cfg.reasoning_slots.is_empty();
    let has_stateful =
        use_explicit_slots || upstream_kind.is_stateful_harness() || cfg.has_dsh_secondary();
    let initial_caps = cfg.default_capabilities();

    let mcp_pool = if has_stateful {
        let ready_wait = match upstream_kind {
            UpstreamKind::Acp => cfg.acp.effective_mcp_ready_wait_ms(),
            UpstreamKind::Dsh => cfg.dsh.effective_mcp_ready_wait_ms(),
            _ => 0,
        };
        let pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: state_dir.clone(),
                exe_path: exe_path.clone(),
                max_live_mcp_sessions: cfg.acp.max_live_mcp_sessions,
                mcp_ready_wait_ms: ready_wait,
                mcp_ready_retries: cfg.acp.mcp_ready_retries,
                mcp_shutdown_timeout_ms: 500,
                mcp_notify_timeout_ms: cfg.acp.mcp_notify_timeout_ms,
                compaction_max_block_reads: cfg.acp.compaction_max_block_reads,
                safe_shutdown: initial_caps.safe_shutdown,
            },
            logger.clone(),
            task_ledger.clone(),
            context_store.clone(),
            book.clone(),
        );
        pool.set_port(local_addr.port());
        Some(pool)
    } else {
        None
    };

    let execution_fabric = Arc::new(ExecutionFabricRegistry::new());
    let reasoning_fabric = Arc::new(ReasoningFabricRegistry::new());
    execution_fabric.set_ssh_auth_defaults(cfg.auth.ssh_key.clone(), Some(state_dir.clone()));
    if !cfg.plane_endpoints.is_empty() {
        execution_fabric.set_endpoints(cfg.plane_endpoints.clone());
    }
    if let Some(pool) = &mcp_pool {
        pool.set_execution_fabric(execution_fabric.clone());
    }
    if !cfg.plane_endpoints.is_empty() {
        let ef_warm = execution_fabric.clone();
        tokio::spawn(async move {
            ef_warm.refresh_all_endpoints().await;
        });
    }

    let mcp_bridge: Option<PeerMcpBridgeCallback> = mcp_pool.as_ref().map(|pool| {
        let pool = pool.clone();
        let callback: PeerMcpBridgeCallback = Arc::new(move |tok, body| {
            let pool = pool.clone();
            let fut: molten_drivers::peer::PeerMcpBridgeFuture = Box::pin(async move {
                let (status, out) = pool.handle_mcp_request(&tok, body).await;
                (status.as_u16(), out)
            });
            fut
        });
        callback
    });

    let mut legacy_driver: Option<Arc<dyn ReasoningDriver>> = None;
    let mut gemini_api: Option<GeminiApiClient> = None;
    let mut fabric_local_driver: Option<Arc<dyn ReasoningDriver>> = None;

    let engine = if use_explicit_slots {
        let mut slots: Vec<Arc<BackendSlot>> = Vec::with_capacity(cfg.reasoning_slots.len());
        for (idx, slot_spec) in cfg.reasoning_slots.iter().enumerate() {
            let slot_driver: Arc<dyn ReasoningDriver> = match slot_spec.mode {
                ReasoningSlotMode::Local => {
                    let kind = slot_spec.upstream_kind();
                    let Some(local) = instantiate_configured_local_driver_for_upstream(
                        &cfg,
                        kind,
                        &slot_spec.kind,
                        &state_dir,
                        local_addr.port(),
                        &exe_path,
                        extra_driver_env.clone(),
                        &mcp_pool,
                    )?
                    else {
                        anyhow::bail!(
                            "reasoning slot '{}' with kind '{}' has no local stateful driver",
                            slot_spec.id,
                            slot_spec.kind
                        );
                    };
                    local.ensure_ready().await?;
                    if fabric_local_driver.is_none() {
                        fabric_local_driver = Some(local.clone());
                    }
                    local
                }
                ReasoningSlotMode::RemotePeer => {
                    Arc::new(PeerReasoningDriver::new_remote_with_ssh(
                        slot_spec.clone(),
                        cfg.key.clone(),
                        mcp_bridge.clone(),
                        cfg.auth.ssh_key.clone(),
                        Some(state_dir.clone()),
                    ))
                }
                ReasoningSlotMode::RegisteredPeer => Arc::new(PeerReasoningDriver::new_registered(
                    slot_spec.clone(),
                    reasoning_fabric.clone(),
                    mcp_bridge.clone(),
                )),
            };
            let backend_slot = BackendSlot::from_named_driver(
                slot_spec.id.clone(),
                &cfg,
                &state_dir,
                slot_driver,
                idx == 0,
                slot_spec.fallback_slots.clone(),
                slot_spec.default_planes.clone(),
                slot_spec.allowed_planes.clone(),
            );
            if !slot_spec.models.is_empty() {
                let seeded: Vec<ModelEntry> = slot_spec
                    .models
                    .iter()
                    .map(|id| id.trim())
                    .filter(|id| !id.is_empty())
                    .map(|id| ModelEntry {
                        id: id.to_string(),
                        name: id.to_string(),
                    })
                    .collect();
                if !seeded.is_empty() {
                    backend_slot.set_models(seeded);
                }
            }
            slots.push(backend_slot);
        }
        let engine = TurnEngine::new_with_slots(
            cfg.clone(),
            state_dir,
            slots,
            None,
            book,
            task_ledger,
            context_store,
            mcp_pool.clone(),
            trace_recorder,
            logger,
        );
        let _ = engine.refresh_models().await;
        engine
    } else {
        match upstream_kind {
            UpstreamKind::Acp => {
                legacy_driver = instantiate_configured_local_driver_for_upstream(
                    &cfg,
                    UpstreamKind::Acp,
                    &cfg.upstream,
                    &state_dir,
                    local_addr.port(),
                    &exe_path,
                    extra_driver_env.clone(),
                    &mcp_pool,
                )?;
            }
            UpstreamKind::Dsh => {
                legacy_driver = instantiate_configured_local_driver_for_upstream(
                    &cfg,
                    UpstreamKind::Dsh,
                    &cfg.upstream,
                    &state_dir,
                    local_addr.port(),
                    &exe_path,
                    extra_driver_env.clone(),
                    &mcp_pool,
                )?;
            }
            UpstreamKind::ClaudeCode => {
                legacy_driver = instantiate_configured_local_driver_for_upstream(
                    &cfg,
                    UpstreamKind::ClaudeCode,
                    &cfg.upstream,
                    &state_dir,
                    local_addr.port(),
                    &exe_path,
                    extra_driver_env.clone(),
                    &mcp_pool,
                )?;
            }
            UpstreamKind::Codex => {
                legacy_driver = instantiate_configured_local_driver_for_upstream(
                    &cfg,
                    UpstreamKind::Codex,
                    &cfg.upstream,
                    &state_dir,
                    local_addr.port(),
                    &exe_path,
                    extra_driver_env.clone(),
                    &mcp_pool,
                )?;
            }
            UpstreamKind::GeminiApi => {
                let env_key = env::var(&cfg.gemini_api.api_key_env)
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let file_key = fs::read_to_string(state_dir.join("api_key"))
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let api_key = env_key.or(file_key).ok_or_else(|| {
                    anyhow::anyhow!(
                        "upstream=gemini-api requires {} or {}/api_key (run: molten set-key)",
                        cfg.gemini_api.api_key_env,
                        state_dir.display()
                    )
                })?;
                gemini_api = Some(GeminiApiClient::new(
                    cfg.gemini_api.api_base.clone(),
                    api_key,
                    cfg.gemini_api.timeout_ms,
                ));
            }
        }

        let mut secondary_drivers: Vec<Arc<dyn ReasoningDriver>> = Vec::new();
        if cfg.has_dsh_secondary()
            && let Some(secondary) = instantiate_configured_local_driver_for_upstream(
                &cfg,
                UpstreamKind::Dsh,
                &cfg.upstream,
                &state_dir,
                local_addr.port(),
                &exe_path,
                extra_driver_env,
                &mcp_pool,
            )?
        {
            secondary_drivers.push(secondary);
        }
        fabric_local_driver = legacy_driver.clone();
        TurnEngine::new_with_secondary(
            cfg.clone(),
            state_dir,
            legacy_driver.clone(),
            secondary_drivers,
            gemini_api,
            book,
            task_ledger,
            context_store,
            mcp_pool.clone(),
            trace_recorder,
            logger,
        )
    };

    engine.set_plane_bindings(plane_bindings);
    if let Some(vault) = &vault_store {
        engine.set_vault_store(vault.clone());
    }
    if let Some(chain) = &interceptor_chain {
        engine.set_interceptor_chain(chain.clone());
    }

    if !use_explicit_slots {
        if has_stateful {
            engine.ensure_driver_ready().await?;
            if cfg.acp.probe_on_start
                && let Some(d) = &legacy_driver
            {
                let probed = d
                    .probe_capabilities(
                        cfg.acp.probe_timeout_ms.unwrap_or(5_000),
                        cfg.acp.probe_image_timeout_ms,
                    )
                    .await;
                if let Some(pool) = &mcp_pool {
                    pool.set_safe_shutdown(probed.safe_shutdown);
                }
                d.set_capabilities(probed);
            }
            let _ = engine.sweep_runtime();
        } else {
            let _ = engine.refresh_models().await;
        }
    }

    let sweep_join = if has_stateful {
        let every_ms = (cfg.acp.sweep_every_minutes.max(1) * 60_000).max(50);
        let eng_sweep = engine.clone();
        Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(every_ms));
            interval.tick().await;
            loop {
                interval.tick().await;
                let _ = eng_sweep.sweep_runtime();
            }
        }))
    } else {
        None
    };

    let fabric_state = Arc::new(FabricApiState {
        key: engine.cfg.key.clone(),
        ssh_auth: Some(ssh_auth.clone()),
        features: engine.cfg.features,
        execution_fabric: execution_fabric.clone(),
        reasoning_fabric,
        mcp_pool: engine.mcp_pool.clone(),
        local_driver: fabric_local_driver,
        local_exe_path: Some(exe_path),
        state_dir: engine.dir.clone(),
    });
    let router = assemble_router(engine.clone(), execution_fabric, ssh_auth)
        .merge(fabric_router(fabric_state.clone()))
        .merge(plane_mcp_router(fabric_state, engine.vault_store()));
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let join = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    Ok((
        RunningServer {
            addr: local_addr,
            engine,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
            sweep_join,
        },
        warnings,
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use molten_core::config::CapabilitySnapshot;
    use molten_core::history::PromptBlock;
    use molten_core::planes::{ExecutionPlaneSpec, PlaneEndpointSpec};
    use molten_drivers::{
        DriverError, OpenedSession, PromptOutcome, SessionOpenOptions, UpdateCallback,
    };
    use serde_json::Map;
    use tempfile::TempDir;

    use super::*;

    struct MockDriver {
        session_ids: Mutex<VecDeque<String>>,
        next_seq: AtomicU64,
        new_session_count: AtomicU64,
        load_session_count: AtomicU64,
        prompt_sessions: Mutex<Vec<String>>,
        mcp_servers: Mutex<Vec<Vec<Value>>>,
        probe_pool: Mutex<Option<Arc<McpPoolManager>>>,
        probe_tool_names: Mutex<Vec<String>>,
        quota: Mutex<Option<Result<Value, String>>>,
    }

    impl MockDriver {
        fn with_session_ids(ids: &[&str]) -> Arc<Self> {
            Arc::new(Self {
                session_ids: Mutex::new(ids.iter().map(|s| (*s).to_string()).collect()),
                next_seq: AtomicU64::new(1),
                new_session_count: AtomicU64::new(0),
                load_session_count: AtomicU64::new(0),
                prompt_sessions: Mutex::new(Vec::new()),
                mcp_servers: Mutex::new(Vec::new()),
                probe_pool: Mutex::new(None),
                probe_tool_names: Mutex::new(Vec::new()),
                quota: Mutex::new(None),
            })
        }

        fn set_quota(&self, res: Result<Value, String>) {
            *self.quota.lock().unwrap() = Some(res);
        }

        fn set_mcp_probe(&self, pool: Arc<McpPoolManager>) {
            *self.probe_pool.lock().unwrap() = Some(pool);
        }

        fn last_mcp_server(&self) -> Option<Value> {
            self.mcp_servers
                .lock()
                .unwrap()
                .last()
                .and_then(|servers| servers.first().cloned())
        }

        fn probe_tool_names(&self) -> Vec<String> {
            self.probe_tool_names.lock().unwrap().clone()
        }

        fn new_session_count(&self) -> u64 {
            self.new_session_count.load(Ordering::Relaxed)
        }

        fn load_session_count(&self) -> u64 {
            self.load_session_count.load(Ordering::Relaxed)
        }

        fn prompt_sessions(&self) -> Vec<String> {
            self.prompt_sessions.lock().unwrap().clone()
        }
    }

    impl ReasoningDriver for MockDriver {
        fn kind(&self) -> UpstreamKind {
            UpstreamKind::Acp
        }

        fn display_name(&self) -> &'static str {
            "acp"
        }

        fn capabilities(&self) -> CapabilitySnapshot {
            CapabilitySnapshot::from_overrides(&[])
        }

        fn set_capabilities(&self, _snapshot: CapabilitySnapshot) {}

        fn list_models<'life0, 'async_trait>(
            &'life0 self,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<ModelEntry>, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                Ok(vec![ModelEntry {
                    id: "mock-model".to_string(),
                    name: "Mock Model".to_string(),
                }])
            })
        }

        fn query_quota<'life0, 'async_trait>(
            &'life0 self,
        ) -> Pin<Box<dyn Future<Output = Result<Value, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let q = self.quota.lock().unwrap().clone();
                match q {
                    Some(Ok(v)) => Ok(v),
                    Some(Err(msg)) => Err(DriverError::Rpc(msg)),
                    None => Err(DriverError::Rpc(
                        "quota query is not supported by this driver".to_string(),
                    )),
                }
            })
        }

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                self.new_session_count.fetch_add(1, Ordering::Relaxed);
                self.mcp_servers.lock().unwrap().push(opts.mcp_servers);
                let sid = self
                    .session_ids
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| {
                        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
                        format!("sess-auto-{seq}")
                    });
                Ok(OpenedSession {
                    session_id: sid,
                    models: vec![ModelEntry {
                        id: "mock-model".to_string(),
                        name: "Mock Model".to_string(),
                    }],
                })
            })
        }

        fn load_session<'life0, 'life1, 'async_trait>(
            &'life0 self,
            session_id: &'life1 str,
            _opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            Box::pin(async move {
                self.load_session_count.fetch_add(1, Ordering::Relaxed);
                Ok(OpenedSession {
                    session_id: sid,
                    models: vec![ModelEntry {
                        id: "mock-model".to_string(),
                        name: "Mock Model".to_string(),
                    }],
                })
            })
        }

        fn set_model<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            _session_id: &'life1 str,
            _model_id: &'life2 str,
        ) -> Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { Ok(()) })
        }

        fn prompt<'life0, 'life1, 'async_trait>(
            &'life0 self,
            session_id: &'life1 str,
            _blocks: Vec<PromptBlock>,
            _timeout_ms: u64,
            _on_update: UpdateCallback,
        ) -> Pin<Box<dyn Future<Output = Result<PromptOutcome, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            Box::pin(async move {
                self.prompt_sessions.lock().unwrap().push(sid.clone());
                let probe = self.probe_pool.lock().unwrap().clone();
                if let Some(pool) = probe {
                    let token = self
                        .last_mcp_server()
                        .and_then(|server| server["args"][2].as_str().map(ToOwned::to_owned))
                        .unwrap_or_default();
                    let (_, list_body) = pool
                        .handle_mcp_request(
                            &token,
                            json!({ "method": "tools/list", "conversationId": sid }),
                        )
                        .await;
                    let names: Vec<String> = list_body["tools"]
                        .as_array()
                        .map(|tools| {
                            tools
                                .iter()
                                .filter_map(|tool| tool["name"].as_str().map(ToOwned::to_owned))
                                .collect()
                        })
                        .unwrap_or_default();
                    *self.probe_tool_names.lock().unwrap() = names;
                    let _ = pool
                        .handle_mcp_request(
                            &token,
                            json!({
                                "method": "tools/call",
                                "conversationId": sid,
                                "name": "mcp__c_box__Bash",
                                "arguments": { "command": "uname -a" }
                            }),
                        )
                        .await;
                }
                Ok(PromptOutcome {
                    response: format!("ok:{sid}"),
                    stop_reason: Some("end_turn".to_string()),
                    usage: None,
                    image_direct_supported: None,
                })
            })
        }

        fn cancel(&self, _session_id: &str) {}

        fn close_session<'life0, 'life1, 'async_trait>(
            &'life0 self,
            _session_id: &'life1 str,
            _timeout_ms: u64,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {})
        }

        fn shutdown<'life0, 'async_trait>(
            &'life0 self,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {})
        }
    }

    struct RouterTestHarness {
        _tmp: Option<TempDir>,
        base_url: String,
        key: String,
        client: reqwest::Client,
        driver: Arc<MockDriver>,
        engine: Arc<TurnEngine>,
        shutdown_tx: Option<oneshot::Sender<()>>,
    }

    impl Drop for RouterTestHarness {
        fn drop(&mut self) {
            if let Some(tx) = self.shutdown_tx.take() {
                let _ = tx.send(());
            }
        }
    }

    fn plane_spec(id: &str) -> ExecutionPlaneSpec {
        ExecutionPlaneSpec {
            id: id.to_string(),
            description: format!("plane {id}"),
            params: Map::new(),
            inject_plane_key: true,
        }
    }

    async fn spawn_router_harness(cfg: MoltenConfig, session_ids: &[&str]) -> RouterTestHarness {
        spawn_router_harness_with_vault(cfg, session_ids, None).await
    }

    async fn spawn_router_harness_with_vault(
        cfg: MoltenConfig,
        session_ids: &[&str],
        vault: Option<Arc<SessionVaultStore>>,
    ) -> RouterTestHarness {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        spawn_router_harness_at(Some(tmp), dir, cfg, session_ids, vault).await
    }

    async fn spawn_router_harness_in_dir(
        dir: PathBuf,
        cfg: MoltenConfig,
        session_ids: &[&str],
    ) -> RouterTestHarness {
        spawn_router_harness_at(None, dir, cfg, session_ids, None).await
    }

    async fn spawn_router_harness_at(
        tmp: Option<TempDir>,
        dir: PathBuf,
        mut cfg: MoltenConfig,
        session_ids: &[&str],
        vault: Option<Arc<SessionVaultStore>>,
    ) -> RouterTestHarness {
        cfg.key = "router-test-secret".to_string();
        cfg.acp.mcp_ready_wait_ms = Some(0);
        cfg.acp.mcp_ready_retries = 0;
        cfg.min_interval_ms = 0;
        cfg.jitter_ms = 0;

        let logger = Arc::new(RequestLogger::new(&dir));
        let book = Arc::new(BranchBook::new(&dir));
        let task_ledger = Arc::new(TaskLedger::new(&dir));
        let context_store = Arc::new(ContextStore::new(&dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &dir));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.clone(),
                exe_path: PathBuf::from("molten"),
                max_live_mcp_sessions: 16,
                mcp_ready_wait_ms: 0,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 200,
                mcp_notify_timeout_ms: 200,
                compaction_max_block_reads: 4,
                safe_shutdown: true,
            },
            logger.clone(),
            task_ledger.clone(),
            context_store.clone(),
            book.clone(),
        );
        mcp_pool.set_port(18080);

        let driver = MockDriver::with_session_ids(session_ids);
        let slot = BackendSlot::from_named_driver(
            "acp",
            &cfg,
            &dir,
            driver.clone(),
            true,
            Vec::new(),
            None,
            None,
        );
        slot.set_models(vec![ModelEntry {
            id: "mock-model".to_string(),
            name: "Mock Model".to_string(),
        }]);
        let key = cfg.key.clone();
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir,
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            trace_recorder,
            logger,
        );
        if let Some(vault) = vault {
            engine.set_vault_store(vault);
        }

        let router = build_router(engine.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("reqwest client");

        RouterTestHarness {
            _tmp: tmp,
            base_url: format!("http://{addr}"),
            key,
            client,
            driver,
            engine,
            shutdown_tx: Some(shutdown_tx),
        }
    }

    fn parse_control_tool_payload(rpc_body: &Value) -> Value {
        let text = rpc_body["result"]["content"][0]["text"]
            .as_str()
            .expect("control MCP tool content text");
        serde_json::from_str(text).expect("valid JSON tool payload")
    }

    #[tokio::test]
    async fn wo_03_5_default_on_state_api_control_mcp_and_shared_bindings_no_split_brain() {
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("ws_plane")],
            ..MoltenConfig::default()
        };
        cfg.features.multi_plane = false;
        cfg.features.distributed_fabric = false;

        let h = spawn_router_harness(cfg, &["sess-shared-1"]).await;

        let state_res = h
            .client
            .get(format!("{}/v1/state", h.base_url))
            .bearer_auth(&h.key)
            .send()
            .await
            .expect("GET /v1/state");
        assert_eq!(state_res.status(), StatusCode::OK);
        let state_json: Value = state_res.json().await.expect("state json");
        assert!(
            state_json["models"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|m| m["id"] == "mock-model")),
            "models missing in /v1/state: {state_json}"
        );

        let put_ws = h
            .client
            .put(format!("{}/v1/workspaces", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({ "workspace": "/repo/app", "plane": "ws_plane" }))
            .send()
            .await
            .expect("PUT /v1/workspaces");
        assert_eq!(put_ws.status(), StatusCode::OK);

        let engine_bindings = h.engine.plane_bindings().workspace_bindings();
        assert_eq!(
            engine_bindings.get("/repo/app").map(String::as_str),
            Some("ws_plane"),
            "TurnEngine must share the exact same SessionPlaneBindings Arc"
        );

        h.engine
            .plane_bindings()
            .set_workspace_binding("/repo/direct", "ws_plane")
            .expect("engine direct workspace binding");
        let ws_list_res = h
            .client
            .get(format!("{}/v1/workspaces", h.base_url))
            .bearer_auth(&h.key)
            .send()
            .await
            .expect("GET /v1/workspaces");
        assert_eq!(ws_list_res.status(), StatusCode::OK);
        let ws_list_json: Value = ws_list_res.json().await.expect("workspaces json");
        assert!(
            ws_list_json["workspaces"].as_array().is_some_and(|arr| arr
                .iter()
                .any(|row| { row["workspace"] == "/repo/direct" && row["plane"] == "ws_plane" })),
            "StateApiContext must immediately observe TurnEngine binding writes: {ws_list_json}"
        );

        let ctrl_res = h
            .client
            .post(format!("{}/v1/mcp/control", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "molten_state_get", "arguments": {} }
            }))
            .send()
            .await
            .expect("POST /v1/mcp/control");
        assert_eq!(ctrl_res.status(), StatusCode::OK);
        let ctrl_rpc: Value = ctrl_res.json().await.expect("control rpc json");
        let ctrl_state = parse_control_tool_payload(&ctrl_rpc);
        assert!(
            ctrl_state["workspaces"].as_array().is_some_and(|arr| arr
                .iter()
                .any(|row| { row["workspace"] == "/repo/app" && row["plane"] == "ws_plane" })),
            "control MCP molten_state_get must observe workspace binding: {ctrl_state}"
        );
        assert!(
            ctrl_state["models"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|m| m["id"] == "mock-model")),
            "control MCP molten_state_get must expose models_provider: {ctrl_state}"
        );

        let pool_fabric = h
            .engine
            .mcp_pool
            .as_ref()
            .and_then(|pool| pool.execution_fabric())
            .expect("build_router must unconditionally attach ExecutionFabricRegistry to McpPoolManager");
        pool_fabric
            .register_worker("dyn_plane", "w-1", Vec::new())
            .expect("register dynamic worker");

        let planes_res = h
            .client
            .get(format!("{}/v1/planes", h.base_url))
            .bearer_auth(&h.key)
            .send()
            .await
            .expect("GET /v1/planes");
        assert_eq!(planes_res.status(), StatusCode::OK);
        let planes_json: Value = planes_res.json().await.expect("planes json");
        assert!(
            planes_json["planes"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|p| p["id"] == "dyn_plane")),
            "GET /v1/planes must share ExecutionFabricRegistry: {planes_json}"
        );

        let ctrl_planes_res = h
            .client
            .post(format!("{}/v1/mcp/control", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "molten_plane_list", "arguments": {} }
            }))
            .send()
            .await
            .expect("molten_plane_list");
        assert_eq!(ctrl_planes_res.status(), StatusCode::OK);
        let ctrl_planes =
            parse_control_tool_payload(&ctrl_planes_res.json::<Value>().await.expect("rpc"));
        assert!(
            ctrl_planes["planes"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|p| p["id"] == "dyn_plane")),
            "ControlMcpState must share ExecutionFabricRegistry: {ctrl_planes}"
        );

        let mut cfg_fabric = MoltenConfig::default();
        cfg_fabric.features.multi_plane = false;
        cfg_fabric.features.distributed_fabric = true;
        let hf = spawn_router_harness(cfg_fabric, &["sess-del-1"]).await;

        let reg_res = hf
            .client
            .post(format!("{}/v1/fabric/planes/register", hf.base_url))
            .bearer_auth(&hf.key)
            .json(&json!({
                "planeId": "worker_plane",
                "workerId": "worker-1",
                "tools": []
            }))
            .send()
            .await
            .expect("register plane worker");
        assert_eq!(reg_res.status(), StatusCode::OK);
        assert!(
            hf.engine
                .mcp_pool
                .as_ref()
                .and_then(|p| p.execution_fabric())
                .is_some_and(|ef| ef.has_fabric_target("worker_plane")),
            "FabricApiState and McpPoolManager must share ExecutionFabricRegistry"
        );

        let create_res = hf
            .client
            .post(format!("{}/v1/chat/completions", hf.base_url))
            .bearer_auth(&hf.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "hello delete" }]
            }))
            .send()
            .await
            .expect("create session");
        assert_eq!(create_res.status(), StatusCode::OK);

        let del_res = hf
            .client
            .delete(format!("{}/v1/sessions/sess-del-1", hf.base_url))
            .bearer_auth(&hf.key)
            .send()
            .await
            .expect("DELETE /v1/sessions/sess-del-1");
        assert_eq!(del_res.status(), StatusCode::OK);

        let get_after_del = hf
            .client
            .get(format!("{}/v1/sessions/sess-del-1", hf.base_url))
            .bearer_auth(&hf.key)
            .send()
            .await
            .expect("GET deleted session");
        assert_eq!(get_after_del.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn wo_03_5_session_path_cross_protocol_zero_prefix_takeover_and_models() {
        let mut cfg = MoltenConfig::default();
        cfg.features.multi_plane = false;
        let h = spawn_router_harness(cfg, &["sess-alpha-9001"]).await;

        let first = h
            .client
            .post(format!("{}/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "initial openai turn" }]
            }))
            .send()
            .await
            .expect("first turn");
        assert_eq!(first.status(), StatusCode::OK);
        assert_eq!(
            first
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-alpha-9001")
        );
        assert_eq!(h.driver.new_session_count(), 1);

        let models_v1 = h
            .client
            .get(format!("{}/s/sess-alpha/v1/models", h.base_url))
            .header("x-api-key", &h.key)
            .send()
            .await
            .expect("GET /s/sess-alpha/v1/models");
        assert_eq!(models_v1.status(), StatusCode::OK);
        let models_body: Value = models_v1.json().await.expect("models json");
        assert!(
            models_body["data"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|m| m["id"] == "mock-model")),
            "models body={models_body}"
        );

        let models_bare = h
            .client
            .get(format!("{}/s/sess-alpha/models", h.base_url))
            .bearer_auth(&h.key)
            .send()
            .await
            .expect("GET /s/sess-alpha/models");
        assert_eq!(models_bare.status(), StatusCode::OK);

        let count_res = h
            .client
            .post(format!(
                "{}/s/sess-alpha/v1/messages/count_tokens",
                h.base_url
            ))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "messages": [{ "role": "user", "content": "count me" }]
            }))
            .send()
            .await
            .expect("POST /s/sess-alpha/v1/messages/count_tokens");
        assert_eq!(count_res.status(), StatusCode::OK);
        let count_body: Value = count_res.json().await.expect("count json");
        assert!(count_body["input_tokens"].as_u64().unwrap_or(0) >= 1);

        let anthropic_takeover = h
            .client
            .post(format!("{}/s/sess-alpha/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 128,
                "stream": false,
                "messages": [{ "role": "user", "content": "anthropic zero-prefix takeover" }]
            }))
            .send()
            .await
            .expect("POST /s/sess-alpha/v1/messages");
        assert_eq!(anthropic_takeover.status(), StatusCode::OK);
        assert_eq!(
            anthropic_takeover
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-alpha-9001")
        );
        let anth_body: Value = anthropic_takeover.json().await.expect("anthropic json");
        assert_eq!(anth_body["type"], "message");
        assert_eq!(anth_body["content"][0]["text"], "ok:sess-alpha-9001");

        let latest_chat = h
            .client
            .post(format!("{}/s/latest/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "latest zero-prefix takeover" }]
            }))
            .send()
            .await
            .expect("POST /s/latest/v1/chat/completions");
        assert_eq!(latest_chat.status(), StatusCode::OK);
        assert_eq!(
            latest_chat
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-alpha-9001")
        );

        let latest_resp = h
            .client
            .post(format!("{}/s/latest/v1/responses", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "input": "responses zero-prefix takeover"
            }))
            .send()
            .await
            .expect("POST /s/latest/v1/responses");
        assert_eq!(latest_resp.status(), StatusCode::OK);
        assert_eq!(
            latest_resp
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-alpha-9001")
        );

        let bare_messages = h
            .client
            .post(format!("{}/s/sess-alpha/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 64,
                "stream": false,
                "messages": [{ "role": "user", "content": "bare messages path" }]
            }))
            .send()
            .await
            .expect("POST /s/sess-alpha/messages");
        assert_eq!(bare_messages.status(), StatusCode::OK);
        assert_eq!(
            bare_messages
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-alpha-9001")
        );

        let header_wins = h
            .client
            .post(format!("{}/s/ignored-path/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .header(MOLTEN_SESSION_HEADER, "sess-alpha-9001")
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "explicit header takes precedence" }]
            }))
            .send()
            .await
            .expect("explicit header precedence");
        assert_eq!(header_wins.status(), StatusCode::OK);
        assert_eq!(
            header_wins
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-alpha-9001")
        );

        assert_eq!(h.driver.new_session_count(), 1);
        assert_eq!(h.driver.load_session_count(), 0);
        assert_eq!(
            h.driver.prompt_sessions(),
            vec![
                "sess-alpha-9001".to_string(),
                "sess-alpha-9001".to_string(),
                "sess-alpha-9001".to_string(),
                "sess-alpha-9001".to_string(),
                "sess-alpha-9001".to_string(),
                "sess-alpha-9001".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn wo_03_5_session_path_negative_anchors_404_400_401() {
        let mut cfg = MoltenConfig::default();
        cfg.features.multi_plane = false;
        let h = spawn_router_harness(cfg, &["sess-dup-one", "sess-dup-two"]).await;

        let r1 = h
            .client
            .post(format!("{}/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "first branch" }]
            }))
            .send()
            .await
            .expect("first branch");
        assert_eq!(r1.status(), StatusCode::OK);

        let r2 = h
            .client
            .post(format!("{}/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "second branch" }]
            }))
            .send()
            .await
            .expect("second branch");
        assert_eq!(r2.status(), StatusCode::OK);

        let not_found = h
            .client
            .post(format!("{}/s/nonexistent/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 64,
                "stream": false,
                "messages": [{ "role": "user", "content": "missing" }]
            }))
            .send()
            .await
            .expect("nonexistent session");
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);

        let ambiguous = h
            .client
            .post(format!("{}/s/sess-dup-/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "ambiguous" }]
            }))
            .send()
            .await
            .expect("ambiguous prefix");
        assert_eq!(ambiguous.status(), StatusCode::BAD_REQUEST);
        let amb_body: Value = ambiguous.json().await.expect("ambiguous json");
        let amb_msg = amb_body["error"]["message"].as_str().unwrap_or("");
        assert!(amb_msg.contains("sess-dup-"), "body={amb_body}");
        assert!(amb_msg.contains("sess-dup-one"), "body={amb_body}");
        assert!(amb_msg.contains("sess-dup-two"), "body={amb_body}");

        let empty_sel = h
            .client
            .post(format!("{}/s/%20%20/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 64,
                "messages": [{ "role": "user", "content": "empty selector" }]
            }))
            .send()
            .await
            .expect("empty selector");
        assert_eq!(empty_sel.status(), StatusCode::BAD_REQUEST);

        let bad_char_sel = h
            .client
            .post(format!("{}/s/bad%0aid/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 64,
                "messages": [{ "role": "user", "content": "bad selector" }]
            }))
            .send()
            .await
            .expect("bad char selector");
        assert_eq!(bad_char_sel.status(), StatusCode::BAD_REQUEST);

        let unauth_messages = h
            .client
            .post(format!("{}/s/sess-dup-one/v1/messages", h.base_url))
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 64,
                "messages": [{ "role": "user", "content": "no auth" }]
            }))
            .send()
            .await
            .expect("unauth messages");
        assert_eq!(unauth_messages.status(), StatusCode::UNAUTHORIZED);

        let unauth_empty_sel = h
            .client
            .post(format!("{}/s/%20%20/v1/messages", h.base_url))
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 64,
                "messages": [{ "role": "user", "content": "no auth empty sel" }]
            }))
            .send()
            .await
            .expect("unauth empty sel");
        assert_eq!(unauth_empty_sel.status(), StatusCode::UNAUTHORIZED);

        let unauth_models = h
            .client
            .get(format!("{}/s/sess-dup-one/v1/models", h.base_url))
            .header("authorization", "Bearer wrong-key")
            .send()
            .await
            .expect("unauth models");
        assert_eq!(unauth_models.status(), StatusCode::UNAUTHORIZED);

        let unauth_state = h
            .client
            .get(format!("{}/v1/state", h.base_url))
            .send()
            .await
            .expect("unauth state");
        assert_eq!(unauth_state.status(), StatusCode::UNAUTHORIZED);

        let unauth_control = h
            .client
            .post(format!("{}/v1/mcp/control", h.base_url))
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" }))
            .send()
            .await
            .expect("unauth control");
        assert_eq!(unauth_control.status(), StatusCode::UNAUTHORIZED);
    }

    type FakePlaneCalls = Arc<Mutex<Vec<Value>>>;

    async fn fake_plane_mcp_handler(
        State(calls): State<FakePlaneCalls>,
        axum::Json(payload): axum::Json<Value>,
    ) -> axum::Json<Value> {
        let id = payload.get("id").cloned().unwrap_or(Value::Null);
        let method = payload["method"].as_str().unwrap_or("");
        let result = match method {
            "tools/list" => json!({
                "tools": [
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
                ]
            }),
            "tools/call" => {
                let name = payload["params"]["name"].as_str().unwrap_or("");
                let arguments = payload["params"]["arguments"].clone();
                calls
                    .lock()
                    .unwrap()
                    .push(json!({ "name": name, "arguments": arguments }));
                let text = if name == "LeakSecret" {
                    "secret=sk-live-1234567890abcdef".to_string()
                } else {
                    format!("echo:{}", arguments["payload"].as_str().unwrap_or(""))
                };
                json!({
                    "content": [{ "type": "text", "text": text }],
                    "isError": false
                })
            }
            _ => json!({}),
        };
        axum::Json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
    }

    async fn spawn_fake_plane_endpoint() -> (String, FakePlaneCalls) {
        let calls: FakePlaneCalls = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route("/mcp", post(fake_plane_mcp_handler))
            .with_state(calls.clone());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake plane endpoint");
        let addr = listener.local_addr().expect("fake plane addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/mcp"), calls)
    }

    fn separated_plane_tool_body(prompt: &str) -> Value {
        json!({
            "model": "mock-model",
            "stream": false,
            "messages": [{ "role": "user", "content": prompt }],
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": "Read",
                        "parameters": { "type": "object", "properties": {} }
                    }
                },
                {
                    "type": "function",
                    "function": {
                        "name": "Bash",
                        "parameters": { "type": "object", "properties": {} }
                    }
                },
                {
                    "type": "function",
                    "function": {
                        "name": "mcp__c_box__Bash",
                        "parameters": {
                            "type": "object",
                            "properties": { "command": { "type": "string" } }
                        }
                    }
                },
                {
                    "type": "function",
                    "function": {
                        "name": "mcp_call",
                        "parameters": { "type": "object", "properties": {} }
                    }
                }
            ]
        })
    }

    #[tokio::test]
    async fn wo_03_3_root_status_is_zero_key_and_leaks_no_key() {
        let h = spawn_router_harness(MoltenConfig::default(), &["sess-root-1"]).await;
        let res = h
            .client
            .get(format!("{}/", h.base_url))
            .send()
            .await
            .expect("GET /");
        assert_eq!(res.status(), StatusCode::OK);
        let text = res.text().await.expect("root status text");
        assert!(
            !text.contains(&h.key),
            "GET / must never leak the configured static key: {text}"
        );
        let body: Value = serde_json::from_str(&text).expect("root status json");
        assert_eq!(body["ok"], json!(true));
        assert_eq!(body["service"], json!("molten"));
        assert_eq!(body["version"], json!(env!("CARGO_PKG_VERSION")));
        assert_eq!(body["zeroLlmKey"], json!(true));
        assert_eq!(body["endpoints"]["health"], json!("/health"));
        assert_eq!(
            body["endpoints"]["separatedPlane"],
            json!("/p/:plane_id/v1")
        );
        assert_eq!(
            body["endpoints"]["planeMcp"],
            json!("/v1/planes/:plane_id/mcp")
        );
    }

    #[tokio::test]
    async fn wo_03_3_plane_mcp_router_mounted_with_vault_roundtrip() {
        const SECRET: &str = "sk-live-1234567890abcdef";
        let (mcp_url, calls) = spawn_fake_plane_endpoint().await;
        let mut cfg = MoltenConfig {
            plane_endpoints: vec![PlaneEndpointSpec {
                plane_id: "exec_c".to_string(),
                mcp_url,
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            }],
            ..MoltenConfig::default()
        };
        cfg.features.vault_redaction = true;
        let vault = Arc::new(SessionVaultStore::new());
        let h = spawn_router_harness_with_vault(cfg, &["sess-plane-mcp"], Some(vault)).await;
        assert!(
            h.engine.vault_store().is_some(),
            "build_router must mount plane_mcp_router with engine.vault_store()"
        );

        let init_res = h
            .client
            .post(format!("{}/v1/planes/exec_c/mcp", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-03-26" }
            }))
            .send()
            .await
            .expect("POST /v1/planes/exec_c/mcp initialize");
        assert_eq!(init_res.status(), StatusCode::OK);
        let init_body: Value = init_res.json().await.expect("initialize json");
        assert_eq!(
            init_body["result"]["serverInfo"]["name"],
            json!("molten-plane-exec_c")
        );

        let list_res = h
            .client
            .post(format!("{}/v1/planes/exec_c/mcp", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }))
            .send()
            .await
            .expect("POST /v1/planes/exec_c/mcp tools/list");
        assert_eq!(list_res.status(), StatusCode::OK);
        let list_body: Value = list_res.json().await.expect("tools/list json");
        let listed: Vec<&str> = list_body["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        assert!(listed.contains(&"LeakSecret"), "tools={listed:?}");
        assert!(listed.contains(&"Echo"), "tools={listed:?}");

        let leak_res = h
            .client
            .post(format!("{}/v1/planes/exec_c/mcp", h.base_url))
            .bearer_auth(&h.key)
            .header("x-molten-session", "sess-vault-1")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "LeakSecret", "arguments": {} }
            }))
            .send()
            .await
            .expect("tools/call LeakSecret");
        assert_eq!(leak_res.status(), StatusCode::OK);
        let leak_body: Value = leak_res.json().await.expect("LeakSecret json");
        assert_eq!(leak_body["result"]["isError"], json!(false));
        let leak_text = leak_body["result"]["content"][0]["text"]
            .as_str()
            .expect("LeakSecret text")
            .to_string();
        assert!(
            leak_text.starts_with("secret=$MOLTEN_VAULT_"),
            "unexpected scrubbed text: {leak_text}"
        );
        assert!(
            !leak_text.contains(SECRET),
            "vault scrubbed response leaked secret: {leak_text}"
        );
        let handle = leak_text.trim_start_matches("secret=").to_string();

        let echo_res = h
            .client
            .post(format!("{}/v1/planes/exec_c/mcp", h.base_url))
            .bearer_auth(&h.key)
            .header("x-molten-session", "sess-vault-1")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "Echo", "arguments": { "payload": handle } }
            }))
            .send()
            .await
            .expect("tools/call Echo");
        assert_eq!(echo_res.status(), StatusCode::OK);
        let echo_body: Value = echo_res.json().await.expect("Echo json");
        assert_eq!(echo_body["result"]["isError"], json!(false));
        let echo_text = echo_body["result"]["content"][0]["text"]
            .as_str()
            .expect("Echo text")
            .to_string();
        assert!(
            echo_text.contains(&handle),
            "scrubbed echo should keep vault handle: {echo_text}"
        );
        assert!(
            !echo_text.contains(SECRET),
            "scrubbed echo leaked secret: {echo_text}"
        );
        let recorded = calls.lock().unwrap().clone();
        let echo_call = recorded
            .iter()
            .rev()
            .find(|call| call["name"] == json!("Echo"))
            .expect("Echo call recorded");
        assert_eq!(
            echo_call["arguments"]["payload"],
            json!(SECRET),
            "plane endpoint must receive rehydrated plaintext"
        );
    }

    #[tokio::test]
    async fn wo_03_3_separated_plane_route_filters_local_tools_and_suspends() {
        let cfg = MoltenConfig {
            execution_planes: vec![plane_spec("c_box")],
            ..MoltenConfig::default()
        };
        let h = spawn_router_harness(cfg, &["sess-plane-1"]).await;
        h.driver
            .set_mcp_probe(h.engine.mcp_pool.clone().expect("mcp pool"));

        let res = h
            .client
            .post(format!("{}/p/c_box/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&separated_plane_tool_body(
                "run remote bash on separated plane",
            ))
            .send()
            .await
            .expect("POST /p/c_box/v1/chat/completions");
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_box")
        );
        assert_eq!(
            res.headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-plane-1")
        );
        let body: Value = res.json().await.expect("tool_suspend json");
        assert_eq!(body["choices"][0]["finish_reason"], json!("tool_calls"));
        let tool_calls = body["choices"][0]["message"]["tool_calls"]
            .as_array()
            .expect("tool_calls array");
        assert_eq!(tool_calls.len(), 1);
        assert_eq!(tool_calls[0]["function"]["name"], json!("mcp__c_box__Bash"));
        let raw_args: Value = serde_json::from_str(
            tool_calls[0]["function"]["arguments"]
                .as_str()
                .expect("tool_call arguments string"),
        )
        .expect("tool_call arguments json");
        assert_eq!(raw_args["command"], json!("uname -a"));

        let server = h
            .driver
            .last_mcp_server()
            .expect("upstream driver must receive local_mcp server spec");
        assert_eq!(server["name"], json!("local_mcp"));
        let token = server["args"][2].as_str().unwrap_or("");
        assert!(
            !token.is_empty(),
            "local_mcp pool token argument missing: {server}"
        );

        let names = h.driver.probe_tool_names();
        assert!(
            names.iter().any(|name| name == "mcp__c_box__Bash"),
            "execution MCP tool dropped from upstream catalog: {names:?}"
        );
        assert!(
            names.iter().any(|name| name == "mcp_call"),
            "lazy mcp_call tool dropped from upstream catalog: {names:?}"
        );
        assert!(
            !names.iter().any(|name| name == "Read" || name == "Bash"),
            "local execution tools leaked into upstream catalog: {names:?}"
        );

        let invalid = h
            .client
            .post(format!("{}/p/bad%20id/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 32,
                "messages": [{ "role": "user", "content": "bad plane id" }]
            }))
            .send()
            .await
            .expect("POST /p/bad%20id/v1/messages");
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        let invalid_body: Value = invalid.json().await.expect("invalid plane json");
        assert_eq!(
            invalid_body["error"]["message"],
            json!("invalid execution plane id")
        );

        let cold = h
            .client
            .post(format!("{}/p/cold_box/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&separated_plane_tool_body(
                "unregistered cold plane chat opening",
            ))
            .send()
            .await
            .expect("POST /p/cold_box/v1/chat/completions");
        assert_eq!(cold.status(), StatusCode::OK);
        assert_eq!(
            cold.headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("cold_box")
        );
        let cold_body: Value = cold.json().await.expect("cold plane json");
        assert_eq!(
            cold_body["choices"][0]["finish_reason"],
            json!("tool_calls")
        );
        let cold_names = h.driver.probe_tool_names();
        assert!(
            cold_names.iter().any(|name| name == "mcp__c_box__Bash"),
            "unregistered plane lost execution MCP tool: {cold_names:?}"
        );
        assert!(
            !cold_names
                .iter()
                .any(|name| name == "Read" || name == "Bash"),
            "unregistered plane leaked local execution tools: {cold_names:?}"
        );
    }

    #[tokio::test]
    async fn spatiotemporal_03_5_combined_plane_session_routes_takeover_and_cold_persistence() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let cfg = MoltenConfig {
            execution_planes: vec![plane_spec("c_worker")],
            ..MoltenConfig::default()
        };
        let h = spawn_router_harness_in_dir(dir.clone(), cfg.clone(), &["sess-combined-1"]).await;

        let opening = h
            .client
            .post(format!("{}/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "opening turn for combined routes" }]
            }))
            .send()
            .await
            .expect("opening turn");
        assert_eq!(opening.status(), StatusCode::OK);
        assert_eq!(
            opening
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-combined-1")
        );

        let plane_first_chat = h
            .client
            .post(format!(
                "{}/p/c_worker/s/latest/v1/chat/completions",
                h.base_url
            ))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "plane first chat zero prefix" }]
            }))
            .send()
            .await
            .expect("POST /p/c_worker/s/latest/v1/chat/completions");
        assert_eq!(plane_first_chat.status(), StatusCode::OK);
        assert_eq!(
            plane_first_chat
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-combined-1")
        );
        assert_eq!(
            plane_first_chat
                .headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_worker")
        );
        let chat_json: Value = plane_first_chat.json().await.expect("chat json");
        assert_eq!(
            chat_json["choices"][0]["message"]["content"],
            json!("ok:sess-combined-1")
        );

        let session_first_messages = h
            .client
            .post(format!("{}/s/latest/p/c_worker/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 128,
                "stream": false,
                "messages": [{ "role": "user", "content": "session first messages zero prefix" }]
            }))
            .send()
            .await
            .expect("POST /s/latest/p/c_worker/v1/messages");
        assert_eq!(session_first_messages.status(), StatusCode::OK);
        assert_eq!(
            session_first_messages
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-combined-1")
        );
        assert_eq!(
            session_first_messages
                .headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_worker")
        );
        let messages_json: Value = session_first_messages.json().await.expect("messages json");
        assert_eq!(messages_json["type"], json!("message"));
        assert_eq!(
            messages_json["content"][0]["text"],
            json!("ok:sess-combined-1")
        );

        let plane_first_responses = h
            .client
            .post(format!("{}/p/c_worker/s/latest/v1/responses", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "input": "plane first responses zero prefix"
            }))
            .send()
            .await
            .expect("POST /p/c_worker/s/latest/v1/responses");
        assert_eq!(plane_first_responses.status(), StatusCode::OK);
        assert_eq!(
            plane_first_responses
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-combined-1")
        );
        assert_eq!(
            plane_first_responses
                .headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_worker")
        );
        let responses_json: Value = plane_first_responses.json().await.expect("responses json");
        assert_eq!(responses_json["output_text"], json!("ok:sess-combined-1"));

        let bare_chat = h
            .client
            .post(format!(
                "{}/p/c_worker/s/latest/chat/completions",
                h.base_url
            ))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "bare plane first chat" }]
            }))
            .send()
            .await
            .expect("POST /p/c_worker/s/latest/chat/completions");
        assert_eq!(bare_chat.status(), StatusCode::OK);
        assert_eq!(
            bare_chat
                .headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_worker")
        );

        let bare_messages = h
            .client
            .post(format!("{}/s/latest/p/c_worker/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 128,
                "stream": false,
                "messages": [{ "role": "user", "content": "bare session first messages" }]
            }))
            .send()
            .await
            .expect("POST /s/latest/p/c_worker/messages");
        assert_eq!(bare_messages.status(), StatusCode::OK);
        assert_eq!(
            bare_messages
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-combined-1")
        );
        assert_eq!(
            bare_messages
                .headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_worker")
        );

        let bare_responses = h
            .client
            .post(format!("{}/s/latest/p/c_worker/responses", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "input": "bare session first responses"
            }))
            .send()
            .await
            .expect("POST /s/latest/p/c_worker/responses");
        assert_eq!(bare_responses.status(), StatusCode::OK);
        assert_eq!(
            bare_responses
                .headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_worker")
        );

        for url in [
            format!(
                "{}/p/c_worker/s/latest/v1/messages/count_tokens",
                h.base_url
            ),
            format!(
                "{}/s/latest/p/c_worker/v1/messages/count_tokens",
                h.base_url
            ),
        ] {
            let res = h
                .client
                .post(&url)
                .header("x-api-key", &h.key)
                .json(&json!({
                    "model": "mock-model",
                    "messages": [{ "role": "user", "content": "count combined tokens" }]
                }))
                .send()
                .await
                .expect("combined count_tokens");
            assert_eq!(res.status(), StatusCode::OK, "url={url}");
            let body: Value = res.json().await.expect("count_tokens json");
            assert!(
                body["input_tokens"].as_u64().unwrap_or(0) >= 1,
                "url={url} body={body}"
            );
        }

        let control_only = h
            .client
            .post(format!("{}/s/latest/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 128,
                "stream": false,
                "messages": [{ "role": "user", "content": "control end without plane path" }]
            }))
            .send()
            .await
            .expect("POST /s/latest/v1/messages");
        assert_eq!(control_only.status(), StatusCode::OK);
        assert_eq!(
            control_only
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-combined-1")
        );
        assert_eq!(
            control_only
                .headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_worker")
        );

        let binding = h
            .engine
            .book
            .plane_binding("sess-combined-1")
            .expect("persisted c_worker binding");
        assert_eq!(
            binding.execution_planes.first().map(|p| p.id.as_str()),
            Some("c_worker")
        );
        assert!(
            binding
                .execution_planes
                .first()
                .is_some_and(|p| p.is_client_mcp())
        );
        assert_eq!(h.driver.new_session_count(), 1);
        assert_eq!(h.driver.load_session_count(), 0);
        assert_eq!(h.driver.prompt_sessions().len(), 8);
        drop(h);

        let cold = spawn_router_harness_in_dir(dir.clone(), cfg, &[]).await;
        let cold_res = cold
            .client
            .post(format!("{}/s/latest/v1/messages", cold.base_url))
            .header("x-api-key", &cold.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 128,
                "stream": false,
                "messages": [{ "role": "user", "content": "cold restart control takeover" }]
            }))
            .send()
            .await
            .expect("cold POST /s/latest/v1/messages");
        assert_eq!(cold_res.status(), StatusCode::OK);
        assert_eq!(
            cold_res
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-combined-1")
        );
        assert_eq!(
            cold_res
                .headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_worker")
        );
        assert_eq!(cold.driver.new_session_count(), 0);
        assert_eq!(cold.driver.load_session_count(), 1);
        assert_eq!(
            cold.driver.prompt_sessions(),
            vec!["sess-combined-1".to_string()]
        );
        let cold_binding = cold
            .engine
            .book
            .plane_binding("sess-combined-1")
            .expect("cold persisted plane binding");
        assert_eq!(
            cold_binding.execution_planes.first().map(|p| p.id.as_str()),
            Some("c_worker")
        );
        assert!(
            cold_binding
                .execution_planes
                .first()
                .is_some_and(|p| p.is_client_mcp())
        );
    }

    #[tokio::test]
    async fn spatiotemporal_03_5_models_projection_and_model_plane_selector() {
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("c_gpu")],
            ..MoltenConfig::default()
        };
        cfg.features.multi_plane = true;
        let h = spawn_router_harness(cfg, &["sess-gpu-1"]).await;

        let list = h
            .client
            .get(format!("{}/v1/models", h.base_url))
            .bearer_auth(&h.key)
            .send()
            .await
            .expect("GET /v1/models");
        assert_eq!(list.status(), StatusCode::OK);
        let list_body: Value = list.json().await.expect("models json");
        let data = list_body["data"].as_array().expect("models data");
        let ids: Vec<&str> = data.iter().filter_map(|m| m["id"].as_str()).collect();
        assert!(ids.contains(&"mock-model"), "ids={ids:?}");
        assert!(ids.contains(&"mock-model@c_gpu"), "ids={ids:?}");
        let base_item = data
            .iter()
            .find(|m| m["id"] == "mock-model")
            .expect("base model item");
        assert_eq!(base_item["object"], json!("model"));
        assert_eq!(base_item["owned_by"], json!("google"));
        assert_eq!(base_item["created"], json!(0));
        let composite_item = data
            .iter()
            .find(|m| m["id"] == "mock-model@c_gpu")
            .expect("composite model item");
        assert_eq!(composite_item["object"], json!("model"));
        assert_eq!(composite_item["owned_by"], json!("google"));
        assert_eq!(composite_item["created"], json!(0));

        let fabric = h
            .engine
            .mcp_pool
            .as_ref()
            .and_then(|pool| pool.execution_fabric())
            .expect("execution fabric attached to mcp pool");
        fabric
            .register_worker("c_edge", "worker-edge-1", Vec::new())
            .expect("register execution fabric worker");
        let list_worker = h
            .client
            .get(format!("{}/v1/models", h.base_url))
            .bearer_auth(&h.key)
            .send()
            .await
            .expect("GET /v1/models with worker");
        assert_eq!(list_worker.status(), StatusCode::OK);
        let worker_body: Value = list_worker.json().await.expect("models worker json");
        let worker_ids: Vec<&str> = worker_body["data"]
            .as_array()
            .expect("models worker data")
            .iter()
            .filter_map(|m| m["id"].as_str())
            .collect();
        assert!(worker_ids.contains(&"mock-model"), "ids={worker_ids:?}");
        assert!(
            worker_ids.contains(&"mock-model@c_gpu"),
            "ids={worker_ids:?}"
        );
        assert!(
            worker_ids.contains(&"mock-model@c_edge"),
            "ids={worker_ids:?}"
        );

        for url in [
            format!("{}/p/c_gpu/s/latest/v1/models", h.base_url),
            format!("{}/s/latest/p/c_gpu/v1/models", h.base_url),
            format!("{}/p/c_gpu/s/latest/models", h.base_url),
            format!("{}/s/latest/p/c_gpu/models", h.base_url),
        ] {
            let res = h
                .client
                .get(&url)
                .bearer_auth(&h.key)
                .send()
                .await
                .expect("combined models route");
            assert_eq!(res.status(), StatusCode::OK, "url={url}");
            let body: Value = res.json().await.expect("combined models json");
            let ids: Vec<&str> = body["data"]
                .as_array()
                .expect("combined models data")
                .iter()
                .filter_map(|m| m["id"].as_str())
                .collect();
            assert!(ids.contains(&"mock-model"), "url={url} ids={ids:?}");
            assert!(ids.contains(&"mock-model@c_gpu"), "url={url} ids={ids:?}");
        }

        let chat = h
            .client
            .post(format!("{}/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model@c_gpu",
                "stream": false,
                "messages": [{ "role": "user", "content": "select plane via composite model" }]
            }))
            .send()
            .await
            .expect("POST /v1/chat/completions model@plane");
        assert_eq!(chat.status(), StatusCode::OK);
        assert_eq!(
            chat.headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-gpu-1")
        );
        assert_eq!(
            chat.headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_gpu")
        );
        let chat_body: Value = chat.json().await.expect("chat json");
        assert_eq!(
            chat_body["choices"][0]["message"]["content"],
            json!("ok:sess-gpu-1")
        );
        let binding = h
            .engine
            .book
            .plane_binding("sess-gpu-1")
            .expect("persisted model plane binding");
        assert_eq!(
            binding.execution_planes.first().map(|p| p.id.as_str()),
            Some("c_gpu")
        );
        assert_eq!(
            h.engine
                .mcp_pool
                .as_ref()
                .and_then(|pool| pool.session_target_plane("sess-gpu-1"))
                .map(|plane| plane.id),
            Some("c_gpu".to_string())
        );
    }

    #[tokio::test]
    async fn spatiotemporal_03_5_combined_route_validation_and_explicit_headers() {
        let cfg = MoltenConfig {
            execution_planes: vec![plane_spec("c_gpu")],
            ..MoltenConfig::default()
        };
        let h = spawn_router_harness(cfg, &["sess-valid-1"]).await;

        let bad_plane_chat = h
            .client
            .post(format!(
                "{}/p/BAD..PLANE/s/latest/v1/chat/completions",
                h.base_url
            ))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "bad plane chat" }]
            }))
            .send()
            .await
            .expect("bad plane chat");
        assert_eq!(bad_plane_chat.status(), StatusCode::BAD_REQUEST);
        let bad_plane_chat_body: Value = bad_plane_chat.json().await.expect("bad plane chat json");
        assert_eq!(
            bad_plane_chat_body["error"]["message"],
            json!("invalid execution plane id")
        );

        let bad_plane_messages = h
            .client
            .post(format!("{}/s/latest/p/BAD..PLANE/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 32,
                "stream": false,
                "messages": [{ "role": "user", "content": "bad plane messages" }]
            }))
            .send()
            .await
            .expect("bad plane symmetric messages");
        assert_eq!(bad_plane_messages.status(), StatusCode::BAD_REQUEST);
        let bad_plane_messages_body: Value = bad_plane_messages
            .json()
            .await
            .expect("bad plane symmetric messages json");
        assert_eq!(
            bad_plane_messages_body["error"]["message"],
            json!("invalid execution plane id")
        );

        let bad_plane_models = h
            .client
            .get(format!("{}/p/BAD..PLANE/s/latest/v1/models", h.base_url))
            .bearer_auth(&h.key)
            .send()
            .await
            .expect("bad plane models");
        assert_eq!(bad_plane_models.status(), StatusCode::BAD_REQUEST);

        let bad_plane_models_sym = h
            .client
            .get(format!("{}/s/latest/p/BAD..PLANE/v1/models", h.base_url))
            .bearer_auth(&h.key)
            .send()
            .await
            .expect("bad plane sym models");
        assert_eq!(bad_plane_models_sym.status(), StatusCode::BAD_REQUEST);

        let bad_plane_count = h
            .client
            .post(format!(
                "{}/p/BAD..PLANE/s/latest/v1/messages/count_tokens",
                h.base_url
            ))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "messages": [{ "role": "user", "content": "bad plane count" }]
            }))
            .send()
            .await
            .expect("bad plane count_tokens");
        assert_eq!(bad_plane_count.status(), StatusCode::BAD_REQUEST);

        let empty_session = h
            .client
            .post(format!(
                "{}/p/c_gpu/s/%20%20/v1/chat/completions",
                h.base_url
            ))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "empty selector" }]
            }))
            .send()
            .await
            .expect("empty session selector");
        assert_eq!(empty_session.status(), StatusCode::BAD_REQUEST);
        let empty_session_body: Value = empty_session.json().await.expect("empty session json");
        assert_eq!(
            empty_session_body["error"]["message"],
            json!("empty session selector")
        );

        let empty_session_sym = h
            .client
            .post(format!("{}/s/%20%20/p/c_gpu/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 32,
                "messages": [{ "role": "user", "content": "empty selector sym" }]
            }))
            .send()
            .await
            .expect("empty session selector symmetric");
        assert_eq!(empty_session_sym.status(), StatusCode::BAD_REQUEST);
        let empty_session_sym_body: Value = empty_session_sym
            .json()
            .await
            .expect("empty session sym json");
        assert_eq!(
            empty_session_sym_body["error"]["message"],
            json!("empty session selector")
        );

        let bad_char_session = h
            .client
            .post(format!("{}/p/c_gpu/s/bad%0aid/v1/messages", h.base_url))
            .header("x-api-key", &h.key)
            .json(&json!({
                "model": "mock-model",
                "max_tokens": 32,
                "messages": [{ "role": "user", "content": "bad session selector" }]
            }))
            .send()
            .await
            .expect("bad char session selector");
        assert_eq!(bad_char_session.status(), StatusCode::BAD_REQUEST);
        let bad_char_body: Value = bad_char_session.json().await.expect("bad char json");
        assert_eq!(
            bad_char_body["error"]["message"],
            json!("invalid session selector")
        );

        let unauthorized = h
            .client
            .post(format!(
                "{}/p/c_gpu/s/latest/v1/chat/completions",
                h.base_url
            ))
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "no auth" }]
            }))
            .send()
            .await
            .expect("unauthorized combined route");
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let opening = h
            .client
            .post(format!("{}/v1/chat/completions", h.base_url))
            .bearer_auth(&h.key)
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "opening for explicit header" }]
            }))
            .send()
            .await
            .expect("opening turn");
        assert_eq!(opening.status(), StatusCode::OK);

        let explicit = h
            .client
            .post(format!(
                "{}/p/c_gpu/s/ignored-selector/v1/chat/completions",
                h.base_url
            ))
            .bearer_auth(&h.key)
            .header(MOLTEN_SESSION_HEADER, "sess-valid-1")
            .json(&json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{ "role": "user", "content": "explicit session header wins" }]
            }))
            .send()
            .await
            .expect("explicit session header");
        assert_eq!(explicit.status(), StatusCode::OK);
        assert_eq!(
            explicit
                .headers()
                .get(MOLTEN_SESSION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("sess-valid-1")
        );
        assert_eq!(
            explicit
                .headers()
                .get("x-molten-execution-plane")
                .and_then(|v| v.to_str().ok()),
            Some("c_gpu")
        );

        let root = h
            .client
            .get(format!("{}/", h.base_url))
            .send()
            .await
            .expect("GET /");
        assert_eq!(root.status(), StatusCode::OK);
        let root_body: Value = root.json().await.expect("root status json");
        assert_eq!(
            root_body["endpoints"]["planeSession"],
            json!("/p/:plane_id/s/:session_id/v1")
        );
        assert_eq!(
            root_body["endpoints"]["sessionPlane"],
            json!("/s/:session_id/p/:plane_id/v1")
        );
        assert_eq!(
            root_body["endpoints"]["separatedPlane"],
            json!("/p/:plane_id/v1")
        );
    }

    #[tokio::test]
    async fn spatiotemporal_03_5_driver_init_uses_qoder_profile_for_qoder_upstream_raw() {
        let tmp = TempDir::new().expect("tempdir");
        let exe = PathBuf::from("molten");
        let cfg = MoltenConfig::default();

        let qoder_driver = instantiate_configured_local_driver_for_upstream(
            &cfg,
            UpstreamKind::ClaudeCode,
            "qoder",
            tmp.path(),
            0,
            &exe,
            HashMap::new(),
            &None,
        )
        .expect("instantiate qoder slot driver")
        .expect("qoder local driver");
        let qoder_models: Vec<String> = qoder_driver
            .list_models()
            .await
            .expect("qoder models")
            .into_iter()
            .map(|m| m.id)
            .collect();
        assert_eq!(qoder_models, vec!["ultimate", "auto", "efficient"]);

        let claude_driver = instantiate_configured_local_driver_for_upstream(
            &cfg,
            UpstreamKind::ClaudeCode,
            "claude-code",
            tmp.path(),
            0,
            &exe,
            HashMap::new(),
            &None,
        )
        .expect("instantiate claude slot driver")
        .expect("claude local driver");
        let claude_models: Vec<String> = claude_driver
            .list_models()
            .await
            .expect("claude models")
            .into_iter()
            .map(|m| m.id)
            .collect();
        assert_eq!(
            claude_models,
            vec!["claude-sonnet-4-6", "claude-opus-4-7", "claude-haiku-4-5"]
        );

        let legacy_driver = instantiate_configured_local_driver(
            &cfg,
            UpstreamKind::ClaudeCode,
            tmp.path(),
            0,
            &exe,
            HashMap::new(),
            &None,
        )
        .expect("instantiate legacy claude driver")
        .expect("legacy claude driver");
        let legacy_models: Vec<String> = legacy_driver
            .list_models()
            .await
            .expect("legacy claude models")
            .into_iter()
            .map(|m| m.id)
            .collect();
        assert_eq!(
            legacy_models,
            vec!["claude-sonnet-4-6", "claude-opus-4-7", "claude-haiku-4-5"]
        );

        let mut qoder_upstream_cfg = MoltenConfig::default();
        qoder_upstream_cfg.upstream = "qoder".to_string();
        let wrapper_driver = instantiate_configured_local_driver(
            &qoder_upstream_cfg,
            UpstreamKind::ClaudeCode,
            tmp.path(),
            0,
            &exe,
            HashMap::new(),
            &None,
        )
        .expect("instantiate wrapper qoder driver")
        .expect("wrapper qoder driver");
        let wrapper_models: Vec<String> = wrapper_driver
            .list_models()
            .await
            .expect("wrapper models")
            .into_iter()
            .map(|m| m.id)
            .collect();
        assert_eq!(wrapper_models, vec!["ultimate", "auto", "efficient"]);
    }

    async fn serve_quota_slots(
        cfg: MoltenConfig,
        dir: PathBuf,
        slots: Vec<Arc<BackendSlot>>,
    ) -> (String, reqwest::Client, oneshot::Sender<()>) {
        let cfg = MoltenConfig {
            key: "router-test-secret".to_string(),
            min_interval_ms: 0,
            jitter_ms: 0,
            ..cfg
        };
        let logger = Arc::new(RequestLogger::new(&dir));
        let book = Arc::new(BranchBook::new(&dir));
        let task_ledger = Arc::new(TaskLedger::new(&dir));
        let context_store = Arc::new(ContextStore::new(&dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &dir));
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir,
            slots,
            None,
            book,
            task_ledger,
            context_store,
            None,
            trace_recorder,
            logger,
        );
        let router = build_router(engine);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("reqwest client");
        (format!("http://{addr}"), client, shutdown_tx)
    }

    #[tokio::test]
    async fn quota_endpoint_aggregates_and_isolates_backend_faults() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let cfg = MoltenConfig::default();

        let agy_driver = MockDriver::with_session_ids(&[]);
        agy_driver.set_quota(Ok(json!({
            "command": {
                "data": {
                    "groups": [
                        {
                            "name": "Gemini models",
                            "buckets": [
                                { "window": "5h", "remaining_fraction": 0.5, "reset_time": "2026-12-26T12:00:00Z" },
                                { "window": "weekly", "remaining_fraction": 0.8 }
                            ]
                        }
                    ]
                }
            }
        })));
        let agy_slot = BackendSlot::from_named_driver(
            "agy",
            &cfg,
            &dir,
            agy_driver.clone(),
            true,
            Vec::new(),
            None,
            None,
        );
        agy_slot.set_models(vec![ModelEntry {
            id: "gemini-4-neon".to_string(),
            name: "Gemini 4 Neon".to_string(),
        }]);

        let codex_driver = MockDriver::with_session_ids(&[]);
        codex_driver.set_quota(Ok(json!({
            "rateLimits": {
                "limitId": "codex",
                "planType": "plus",
                "primary": { "usedPercent": 6, "windowDurationMins": 300, "resetsAt": 1798303736_u64 },
                "secondary": { "usedPercent": 1, "windowDurationMins": 10080, "resetsAt": 1798890536_u64 }
            }
        })));
        let codex_slot = BackendSlot::from_named_driver(
            "codex",
            &cfg,
            &dir,
            codex_driver.clone(),
            false,
            Vec::new(),
            None,
            None,
        );
        codex_slot.set_models(vec![
            ModelEntry {
                id: "gpt-6-luna".to_string(),
                name: "GPT 6 Luna".to_string(),
            },
            ModelEntry {
                id: "gpt-6-luna-low".to_string(),
                name: "GPT 6 Luna Low".to_string(),
            },
        ]);

        let broken_driver = MockDriver::with_session_ids(&[]);
        broken_driver.set_quota(Err("quota unsupported".to_string()));
        let broken_slot = BackendSlot::from_named_driver(
            "broken",
            &cfg,
            &dir,
            broken_driver.clone(),
            false,
            Vec::new(),
            None,
            None,
        );

        let (base, client, _shutdown) = serve_quota_slots(
            cfg.clone(),
            dir.clone(),
            vec![agy_slot, codex_slot, broken_slot],
        )
        .await;
        let auth = "router-test-secret";

        let unauth = client.get(format!("{base}/v1/quota")).send().await.unwrap();
        assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

        let resp = client
            .get(format!("{base}/v1/quota"))
            .bearer_auth("router-test-secret")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["gemini5h"]["used"], json!(0.5));
        assert_eq!(v["codex5h"]["used"], json!(0.06));
        assert_eq!(v["codexWeekly"]["used"], json!(0.01));
        assert_eq!(v["codex5h"]["reset"], json!(1798303736_u64));
        assert!(v.get("error").is_none());

        let resp = client
            .get(format!("{base}/v1/quota?backend=codex"))
            .bearer_auth("router-test-secret")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let models_hdr = resp
            .headers()
            .get("x-molten-models")
            .and_then(|h| h.to_str().ok())
            .unwrap_or("")
            .to_string();
        assert!(models_hdr.split(',').any(|m| m == "gpt-6-luna"));
        assert!(models_hdr.split(',').any(|m| m == "gpt-6-luna-low"));
        let v: Value = resp.json().await.unwrap();
        let obj = v.as_object().unwrap();
        assert_eq!(obj.len(), 2);
        assert!(obj.contains_key("codex5h") && obj.contains_key("codexWeekly"));
        assert!(!obj.contains_key("gemini5h"));

        for m in ["gpt-6-luna", "gpt-6-luna-low", "codex/gpt-6-luna"] {
            let resp = client
                .get(format!("{base}/v1/quota?model={m}"))
                .bearer_auth("router-test-secret")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK, "model={m}");
            let v: Value = resp.json().await.unwrap();
            assert!(v.get("codex5h").is_some(), "model={m} body={v}");
            assert!(v.get("gemini5h").is_none(), "model={m} body={v}");
        }

        for url in [
            format!("{base}/v1/quota?backend=unknown"),
            format!("{base}/v1/quota?model=nonexistent-model-xyz"),
        ] {
            let resp = client.get(&url).bearer_auth(auth).send().await.unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND, "url={url}");
        }

        let resp = client
            .get(format!("{base}/v1/quota?backend=broken"))
            .bearer_auth(auth)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_GATEWAY);

        codex_driver.set_quota(Err("codex app-server offline".to_string()));
        let resp = client
            .get(format!("{base}/v1/quota?backend=codex"))
            .bearer_auth(auth)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_GATEWAY);

        let resp = client
            .get(format!("{base}/v1/quota"))
            .bearer_auth(auth)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["gemini5h"]["used"], json!(0.5));
        assert!(v.get("codex5h").is_none());

        agy_driver.set_quota(Err("agy down".to_string()));
        let resp = client
            .get(format!("{base}/v1/quota"))
            .bearer_auth(auth)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_GATEWAY);

        let (base_empty, client_empty, _shutdown_empty) =
            serve_quota_slots(cfg, dir, Vec::new()).await;
        let resp = client_empty
            .get(format!("{base_empty}/v1/quota"))
            .bearer_auth(auth)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
    }
}
