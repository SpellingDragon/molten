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
use molten_core::store::{
    RequestLogger, StateDb, ensure_dir_0700, home_dir, is_loopback_host, now_ms, state_db_path,
};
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
use molten_mcp::pool::{McpPoolManager, McpPoolManagerConfig};
use rand::RngCore;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::UnboundedReceiverStream;

use crate::auth::{MaybePeerIp, auth_router, authorize_request, is_loopback_ip};
use crate::control_mcp::{
    ControlMcpState, authenticated_plane_mcp_router, control_mcp_router, unified_mcp_router,
};
use crate::engine::{
    BackendSlot, ClientAbort, HttpOutcome, MOLTEN_CLIENT_MCP_HEADER, TurnEngine, quota_windows,
};
use crate::fabric_api::{FabricApiState, fabric_router};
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

fn build_control_mcp_state(
    engine: &Arc<TurnEngine>,
    bindings: Arc<SessionPlaneBindings>,
    execution_fabric: Arc<ExecutionFabricRegistry>,
    models_provider: Arc<dyn Fn() -> Vec<Value> + Send + Sync>,
    ssh_auth: Arc<SshAuthVerifier>,
) -> Arc<ControlMcpState> {
    let has_state_dir = !engine.dir.as_os_str().is_empty();
    let vault = resolve_router_vault(engine, engine.cfg.features.vault_redaction, has_state_dir)
        .unwrap_or_else(|| Arc::new(SessionVaultStore::new()));
    let mut control_builder = ControlMcpState::from_config(
        &engine.cfg,
        bindings,
        engine.book.clone(),
        vault,
        engine.clone(),
    )
    .with_state_dir(engine.dir.clone())
    .with_execution_fabric(execution_fabric)
    .with_context_store(engine.context_store.clone())
    .with_models_provider(models_provider)
    .with_ssh_auth(ssh_auth);
    if let Some(pool) = &engine.mcp_pool {
        control_builder = control_builder.with_mcp_pool(pool.clone());
    }
    if let Some(chain) = engine.interceptor_chain() {
        control_builder = control_builder.with_interceptor_chain(chain);
    }
    Arc::new(control_builder)
}

fn assemble_router(
    engine: Arc<TurnEngine>,
    execution_fabric: Arc<ExecutionFabricRegistry>,
    ssh_auth: Arc<SshAuthVerifier>,
) -> Router {
    engine.set_ssh_auth(ssh_auth.clone());
    let bindings = engine.plane_bindings();
    let engine_for_models = engine.clone();
    let models_provider: Arc<dyn Fn() -> Vec<Value> + Send + Sync> =
        Arc::new(move || collect_model_items(&engine_for_models));
    let control = build_control_mcp_state(
        &engine,
        bindings.clone(),
        execution_fabric.clone(),
        models_provider.clone(),
        ssh_auth.clone(),
    );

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
        .merge(control_mcp_router(Arc::clone(&control)))
        .merge(unified_mcp_router(Arc::clone(&control)))
        .merge(authenticated_plane_mcp_router(control))
        .merge(state_api_router(state_ctx))
}

fn resolve_router_vault(
    engine: &TurnEngine,
    vault_redaction: bool,
    has_state_dir: bool,
) -> Option<Arc<SessionVaultStore>> {
    match engine.vault_store() {
        Some(existing) => Some(existing),
        None if vault_redaction => {
            let store = Arc::new(if has_state_dir {
                SessionVaultStore::with_state_dir(&engine.dir).unwrap_or_else(|err| {
                    eprintln!(
                        "[molten] warning: failed to open persistent vault store from {}: {err}",
                        engine.dir.display()
                    );
                    SessionVaultStore::new()
                })
            } else {
                SessionVaultStore::new()
            });
            engine.set_vault_store(store.clone());
            Some(store)
        }
        None => None,
    }
}

pub fn build_router(engine: Arc<TurnEngine>) -> Router {
    let ssh_auth = build_ssh_auth_verifier(&engine.cfg, &engine.dir);
    let execution_fabric = engine
        .mcp_pool
        .as_ref()
        .and_then(|pool| pool.execution_fabric())
        .unwrap_or_else(|| Arc::new(ExecutionFabricRegistry::new()));
    let has_state_dir = !engine.dir.as_os_str().is_empty();
    let has_existing_state = !execution_fabric.plane_execution_states().is_empty();
    let has_persisted_fabric_state = has_state_dir
        && !has_existing_state
        && state_db_path(&engine.dir).is_file()
        && match StateDb::open(&engine.dir) {
            Ok(db) => match db.load_fabric_endpoints() {
                Ok(endpoints) if !endpoints.is_empty() => true,
                Ok(_) => match db.load_plane_catalogs() {
                    Ok(catalogs) => !catalogs.is_empty(),
                    Err(err) => {
                        eprintln!(
                            "[molten] warning: failed to inspect persisted plane catalogs from {}: {err}",
                            engine.dir.display()
                        );
                        false
                    }
                },
                Err(err) => {
                    eprintln!(
                        "[molten] warning: failed to inspect persisted fabric endpoints from {}: {err}",
                        engine.dir.display()
                    );
                    false
                }
            },
            Err(err) => {
                eprintln!(
                    "[molten] warning: failed to open state db {}: {err}",
                    state_db_path(&engine.dir).display()
                );
                false
            }
        };
    execution_fabric.set_ssh_auth_defaults(
        engine.cfg.auth.ssh_key.clone(),
        has_state_dir.then(|| engine.dir.clone()),
    );
    if has_state_dir {
        execution_fabric.set_state_dir(engine.dir.clone());
    }
    if !engine.cfg.plane_endpoints.is_empty() {
        execution_fabric.set_endpoints(engine.cfg.plane_endpoints.clone());
    }
    if has_persisted_fabric_state
        && let Err(err) = execution_fabric.load_persisted_state(&engine.dir)
    {
        eprintln!(
            "[molten] warning: failed to load persisted execution fabric state from {}: {err}",
            engine.dir.display()
        );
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
    assemble_router(engine, execution_fabric, ssh_auth).merge(fabric_router(fabric_state))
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
        None,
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
    slot_id: Option<&str>,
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
                ClaudeCodeHarnessDriver::with_qoder_for_slot(
                    cfg,
                    stream_cfg,
                    state_dir.to_path_buf(),
                    cwd,
                    extra_driver_env,
                    slot_id,
                )
            } else {
                ClaudeCodeHarnessDriver::new_for_slot(
                    cfg,
                    stream_cfg,
                    state_dir.to_path_buf(),
                    cwd,
                    extra_driver_env,
                    slot_id,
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
            let codex_driver = CodexHarnessDriver::new_with_slot(
                cfg,
                &cfg.codex,
                state_dir.to_path_buf(),
                cwd,
                extra_driver_env,
                slot_id,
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
    let mut warnings = cfg
        .validate_with_state_dir(Some(&state_dir))
        .map_err(|e| anyhow::anyhow!(e))?;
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
    let plane_bindings = Arc::new(SessionPlaneBindings::new(&state_dir));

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
    execution_fabric.set_state_dir(state_dir.clone());
    if !cfg.plane_endpoints.is_empty() {
        execution_fabric.set_endpoints(cfg.plane_endpoints.clone());
    }
    if let Err(err) = execution_fabric.load_persisted_state(&state_dir) {
        warnings.push(format!(
            "failed to load persisted execution fabric state from {}: {err}",
            state_dir.display()
        ));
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
        const STARTUP_FAILURE_COOLDOWN_MS: i64 = 60_000;
        let mut slots: Vec<Arc<BackendSlot>> = Vec::with_capacity(cfg.reasoning_slots.len());
        for (idx, slot_spec) in cfg.reasoning_slots.iter().enumerate() {
            let mut startup_failure: Option<String> = None;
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
                        Some(slot_spec.id.as_str()),
                    )?
                    else {
                        anyhow::bail!(
                            "reasoning slot '{}' with kind '{}' has no local stateful driver",
                            slot_spec.id,
                            slot_spec.kind
                        );
                    };
                    match local.ensure_ready().await {
                        Ok(()) => {
                            if fabric_local_driver.is_none() {
                                fabric_local_driver = Some(local.clone());
                            }
                        }
                        Err(err) if idx == 0 => {
                            return Err(anyhow::anyhow!(
                                "primary reasoning slot '{}' ({}) failed startup readiness: {err}",
                                slot_spec.id,
                                slot_spec.kind
                            ));
                        }
                        Err(err) => {
                            startup_failure = Some(err.to_string());
                        }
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
            if let Some(err) = startup_failure {
                backend_slot.cool_down(
                    &state_dir,
                    STARTUP_FAILURE_COOLDOWN_MS,
                    "startup_not_ready",
                );
                // Keep the detailed error (which may contain local paths) in server warnings only.
                warnings.push(format!(
                    "non-primary reasoning slot '{}' ({}) failed startup readiness and is cooling down for {}s: {err}",
                    slot_spec.id,
                    slot_spec.kind,
                    STARTUP_FAILURE_COOLDOWN_MS / 1000
                ));
            }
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
                    None,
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
                    None,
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
                    None,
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
                    None,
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
                None,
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
        .merge(fabric_router(fabric_state));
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
            "build_router must mount authenticated_plane_mcp_router with engine.vault_store()"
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
        assert_eq!(init_body["result"]["serverInfo"]["name"], json!("molten"));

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
            None,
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
            None,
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

        let qoder_upstream_cfg = MoltenConfig {
            upstream: "qoder".to_string(),
            ..Default::default()
        };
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

    async fn spawn_closable_fake_plane_endpoint() -> (String, FakePlaneCalls, oneshot::Sender<()>) {
        let calls: FakePlaneCalls = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route("/mcp", post(fake_plane_mcp_handler))
            .with_state(calls.clone());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind closable fake plane endpoint");
        let addr = listener.local_addr().expect("closable fake plane addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await;
        });
        (format!("http://{addr}/mcp"), calls, shutdown_tx)
    }

    fn test_claude_server_config() -> MoltenConfig {
        let mut cfg = MoltenConfig {
            upstream: "claude-code".to_string(),
            host: "127.0.0.1".to_string(),
            port: 0,
            key: "router-test-secret".to_string(),
            ..MoltenConfig::default()
        };
        cfg.claude.bin = "/bin/true".to_string();
        cfg.acp.probe_on_start = false;
        cfg.features.multi_plane = true;
        cfg.features.vault_redaction = true;
        cfg
    }

    fn test_http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("http client")
    }

    async fn post_jsonrpc(
        client: &reqwest::Client,
        url: &str,
        key: &str,
        headers: &[(&str, &str)],
        payload: Value,
    ) -> (StatusCode, Value) {
        let mut req = client.post(url).bearer_auth(key).json(&payload);
        for (name, value) in headers {
            req = req.header(*name, *value);
        }
        let res = req.send().await.expect("POST jsonrpc");
        let status = res.status();
        let body: Value = res.json().await.expect("jsonrpc response body");
        (status, body)
    }

    #[tokio::test]
    async fn wo_03_5_unified_mcp_bus_serves_blueprints_and_coexists_with_legacy_routes() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let (remote_url, _calls) = spawn_fake_plane_endpoint().await;
        let mut cfg = test_claude_server_config();
        cfg.plane_endpoints = vec![PlaneEndpointSpec {
            plane_id: "exec_c".to_string(),
            mcp_url: remote_url,
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        }];
        let (mut server, _warnings) =
            start_server(cfg, state_dir, PathBuf::from("molten"), HashMap::new())
                .await
                .expect("start_server");
        let base_url = format!("http://127.0.0.1:{}", server.addr.port());
        let client = test_http_client();
        let key = "router-test-secret";

        let get_status = client
            .get(format!("{base_url}/v1/mcp"))
            .bearer_auth(key)
            .send()
            .await
            .expect("GET /v1/mcp")
            .status();
        assert_eq!(get_status, StatusCode::METHOD_NOT_ALLOWED);

        let (init_status, init_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-03-26" }
            }),
        )
        .await;
        assert_eq!(init_status, StatusCode::OK);
        assert_eq!(init_body["result"]["serverInfo"]["name"], json!("molten"));
        assert!(
            init_body["result"]["instructions"]
                .as_str()
                .is_some_and(|s| s.contains("molten://blueprints")),
            "unexpected unified initialize instructions: {init_body}"
        );

        let (bp_status, bp_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "resources/read",
                "params": { "uri": "molten://blueprints" }
            }),
        )
        .await;
        assert_eq!(bp_status, StatusCode::OK);
        let bp_text = bp_body["result"]["contents"][0]["text"]
            .as_str()
            .expect("molten://blueprints text");
        let blueprints: Value = serde_json::from_str(bp_text).expect("blueprints json");
        assert!(
            blueprints.as_array().is_some_and(|arr| !arr.is_empty()),
            "blueprints must be non-empty: {blueprints}"
        );

        let (legacy_status, legacy_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/mcp/control"),
            key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "initialize",
                "params": { "protocolVersion": "2025-03-26" }
            }),
        )
        .await;
        assert_eq!(legacy_status, StatusCode::OK);
        assert_eq!(
            legacy_body["result"]["serverInfo"]["name"],
            json!("molten-control-mcp")
        );

        let (plane_status, plane_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/planes/exec_c/mcp"),
            key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "initialize",
                "params": { "protocolVersion": "2025-03-26" }
            }),
        )
        .await;
        assert_eq!(plane_status, StatusCode::OK);
        assert_eq!(plane_body["result"]["serverInfo"]["name"], json!("molten"));

        server.stop().await;
    }

    #[tokio::test]
    async fn wo_03_5_start_server_persists_dynamic_plane_and_restores_cold_catalog_across_restart()
    {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let (remote_url, _calls, fake_plane_shutdown) = spawn_closable_fake_plane_endpoint().await;
        let key = "router-test-secret";
        let client = test_http_client();

        let (mut server1, warnings1) = start_server(
            test_claude_server_config(),
            state_dir.clone(),
            PathBuf::from("molten"),
            HashMap::new(),
        )
        .await
        .expect("start_server #1");
        assert!(
            warnings1.is_empty(),
            "unexpected startup warnings #1: {warnings1:?}"
        );
        let base1 = format!("http://127.0.0.1:{}", server1.addr.port());

        let (upsert_status, upsert_body) = post_jsonrpc(
            &client,
            &format!("{base1}/v1/mcp"),
            key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_plane_upsert",
                    "arguments": {
                        "id": "exec_dyn",
                        "description": "Dynamic persisted plane",
                        "endpoint_url": remote_url
                    }
                }
            }),
        )
        .await;
        assert_eq!(upsert_status, StatusCode::OK);
        assert_eq!(upsert_body["result"]["isError"], json!(false));
        assert_eq!(
            upsert_body["result"]["structuredContent"]["endpointRegistered"],
            json!(true)
        );
        assert_eq!(
            server1
                .engine
                .book
                .ensure_external_session(Some("sess-restart"), "restart-test"),
            "sess-restart"
        );

        let (bind_status, bind_body) = post_jsonrpc(
            &client,
            &format!("{base1}/v1/mcp"),
            key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_bind_planes",
                    "arguments": {
                        "session_id": "sess-restart",
                        "planes": ["exec_dyn"]
                    }
                }
            }),
        )
        .await;
        assert_eq!(bind_status, StatusCode::OK);
        assert_eq!(bind_body["result"]["isError"], json!(false));

        let (call_status, call_body) = post_jsonrpc(
            &client,
            &format!("{base1}/s/sess-restart/v1/mcp"),
            key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "Echo",
                    "arguments": { "payload": "warm-cache" }
                }
            }),
        )
        .await;
        assert_eq!(call_status, StatusCode::OK);
        assert_eq!(call_body["result"]["isError"], json!(false));
        assert_eq!(
            call_body["result"]["content"][0]["text"],
            json!("echo:warm-cache")
        );

        assert!(!state_dir.join("dynamic_endpoints.json").exists());
        assert!(!state_dir.join("plane_catalogs.json").exists());
        let db = StateDb::open(&state_dir).expect("open state.db");
        let persisted_eps = db.load_fabric_endpoints().expect("load fabric endpoints");
        assert_eq!(
            persisted_eps.get("exec_dyn").map(|ep| ep.mcp_url.as_str()),
            Some(remote_url.as_str())
        );
        let persisted_catalogs = db.load_plane_catalogs().expect("load plane catalogs");
        assert_eq!(persisted_catalogs.get("exec_dyn").map(Vec::len), Some(2));

        server1.stop().await;
        let _ = fake_plane_shutdown.send(());

        let (mut server2, warnings2) = start_server(
            test_claude_server_config(),
            state_dir.clone(),
            PathBuf::from("molten"),
            HashMap::new(),
        )
        .await
        .expect("start_server #2");
        assert!(
            warnings2.is_empty(),
            "unexpected startup warnings #2: {warnings2:?}"
        );
        let base2 = format!("http://127.0.0.1:{}", server2.addr.port());

        let models_body: Value = client
            .get(format!("{base2}/v1/models"))
            .bearer_auth(key)
            .send()
            .await
            .expect("GET /v1/models after restart")
            .json()
            .await
            .expect("models json after restart");
        let model_ids: Vec<&str> = models_body["data"]
            .as_array()
            .expect("models data")
            .iter()
            .filter_map(|item| item["id"].as_str())
            .collect();
        assert!(
            model_ids.contains(&"claude-sonnet-4-6@exec_dyn"),
            "restored dynamic plane missing from /v1/models: {model_ids:?}"
        );

        let planes_body: Value = client
            .get(format!("{base2}/v1/planes"))
            .bearer_auth(key)
            .send()
            .await
            .expect("GET /v1/planes after restart")
            .json()
            .await
            .expect("planes json after restart");
        let restored_plane = planes_body["planes"]
            .as_array()
            .expect("planes array")
            .iter()
            .find(|plane| plane["id"] == json!("exec_dyn"))
            .expect("exec_dyn restored in /v1/planes");
        assert_eq!(restored_plane["endpointUrl"], json!(remote_url));
        assert_eq!(restored_plane["cachedToolCount"], json!(2));

        let (list_status, list_body) = post_jsonrpc(
            &client,
            &format!("{base2}/s/sess-restart/v1/mcp"),
            key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/list",
                "params": {}
            }),
        )
        .await;
        assert_eq!(list_status, StatusCode::OK);
        let tool_names: Vec<&str> = list_body["result"]["tools"]
            .as_array()
            .expect("tools array after restart")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        assert!(tool_names.contains(&"LeakSecret"), "tools={tool_names:?}");
        assert!(tool_names.contains(&"Echo"), "tools={tool_names:?}");

        server2.stop().await;
    }

    #[tokio::test]
    async fn wo_03_5_plane_mcp_and_session_events_share_in_memory_branch_book() {
        const SECRET: &str = "sk-live-1234567890abcdef";
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let (remote_url, _calls) = spawn_fake_plane_endpoint().await;
        let mut cfg = test_claude_server_config();
        cfg.plane_endpoints = vec![PlaneEndpointSpec {
            plane_id: "exec_c".to_string(),
            mcp_url: remote_url,
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        }];
        let (mut server, _warnings) =
            start_server(cfg, state_dir, PathBuf::from("molten"), HashMap::new())
                .await
                .expect("start_server");
        let base_url = format!("http://127.0.0.1:{}", server.addr.port());
        let client = test_http_client();
        let key = "router-test-secret";
        let sid = "sess-shared-book";

        let (leak_status, leak_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/planes/exec_c/mcp"),
            key,
            &[("x-molten-session", sid)],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "LeakSecret", "arguments": {} }
            }),
        )
        .await;
        assert_eq!(leak_status, StatusCode::OK);
        assert_eq!(leak_body["result"]["isError"], json!(false));

        let events_res = client
            .get(format!("{base_url}/v1/sessions/{sid}/events?since_seq=0"))
            .bearer_auth(key)
            .send()
            .await
            .expect("GET /v1/sessions/:id/events");
        assert_eq!(events_res.status(), StatusCode::OK);
        let events_body: Value = events_res.json().await.expect("events json");
        assert_eq!(events_body["sessionId"], json!(sid));
        assert_eq!(events_body["latestSeq"], json!(1));
        assert_eq!(events_body["events"][0]["seq"], json!(1));
        assert_eq!(events_body["events"][0]["planeId"], json!("exec_c"));
        assert_eq!(events_body["events"][0]["toolName"], json!("LeakSecret"));
        assert!(
            !events_body.to_string().contains(SECRET),
            "session events must redact vault secret: {events_body}"
        );

        let book_sync = server
            .engine
            .book
            .sync_session_events(sid, 0, 10)
            .expect("sync from engine.book");
        assert_eq!(book_sync.events.len(), 1);
        assert_eq!(book_sync.events[0].seq, 1);

        let (sync_status, sync_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": { "session_id": sid, "since_seq": 0 }
                }
            }),
        )
        .await;
        assert_eq!(sync_status, StatusCode::OK);
        assert_eq!(sync_body["result"]["isError"], json!(false));
        assert_eq!(
            sync_body["result"]["structuredContent"]["latestSeq"],
            json!(1)
        );
        assert_eq!(
            sync_body["result"]["structuredContent"]["events"][0]["toolName"],
            json!("LeakSecret")
        );

        server.stop().await;
    }

    #[tokio::test]
    async fn wo_03_5_build_router_restores_persisted_state_and_preserves_preseeded_endpoints() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("mkdir state_dir");
        let persisted_url = "http://127.0.0.1:9/dyn/mcp";
        let static_override_url = "http://127.0.0.1:9/static/mcp";
        let cached_tools = vec![json!({
            "name": "CachedRead",
            "inputSchema": { "type": "object", "properties": {} }
        })];
        let db = StateDb::open(&state_dir).expect("open state.db");
        db.upsert_fabric_endpoint_tx(
            &PlaneEndpointSpec {
                plane_id: "exec_persisted".to_string(),
                mcp_url: persisted_url.to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            },
            Some(Some(&cached_tools)),
        )
        .expect("seed exec_persisted");
        db.upsert_fabric_endpoint_tx(
            &PlaneEndpointSpec {
                plane_id: "exec_static".to_string(),
                mcp_url: "http://127.0.0.1:9/shadowed/mcp".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            },
            None,
        )
        .expect("seed shadowed exec_static");
        assert!(!state_dir.join("dynamic_endpoints.json").exists());
        assert!(!state_dir.join("plane_catalogs.json").exists());

        let mut cfg = MoltenConfig {
            plane_endpoints: vec![PlaneEndpointSpec {
                plane_id: "exec_static".to_string(),
                mcp_url: static_override_url.to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            }],
            ..MoltenConfig::default()
        };
        cfg.features.multi_plane = true;
        let h = spawn_router_harness_in_dir(state_dir.clone(), cfg, &["sess-br"]).await;
        assert_eq!(
            h.engine
                .book
                .ensure_external_session(Some("sess-br"), "build-router-test"),
            "sess-br"
        );

        let (_, bind_body) = post_jsonrpc(
            &h.client,
            &format!("{}/v1/mcp", h.base_url),
            &h.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_bind_planes",
                    "arguments": {
                        "session_id": "sess-br",
                        "planes": ["exec_persisted"]
                    }
                }
            }),
        )
        .await;
        assert_eq!(bind_body["result"]["isError"], json!(false));

        let planes_body: Value = h
            .client
            .get(format!("{}/v1/planes", h.base_url))
            .bearer_auth(&h.key)
            .send()
            .await
            .expect("GET /v1/planes")
            .json()
            .await
            .expect("planes json");
        let planes = planes_body["planes"].as_array().expect("planes array");
        let persisted = planes
            .iter()
            .find(|p| p["id"] == json!("exec_persisted"))
            .expect("exec_persisted restored by build_router");
        assert_eq!(persisted["endpointUrl"], json!(persisted_url));
        assert_eq!(persisted["cachedToolCount"], json!(1));
        let static_plane = planes
            .iter()
            .find(|p| p["id"] == json!("exec_static"))
            .expect("exec_static present");
        assert_eq!(static_plane["endpointUrl"], json!(static_override_url));

        let (_, list_body) = post_jsonrpc(
            &h.client,
            &format!("{}/s/sess-br/v1/mcp", h.base_url),
            &h.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
        )
        .await;
        let tool_names: Vec<&str> = list_body["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(tool_names.contains(&"CachedRead"), "tools={tool_names:?}");

        // Second router built over an already-populated ExecutionFabricRegistry must not clobber in-memory endpoints.
        let pre_dir = tmp.path().join("preseeded");
        fs::create_dir_all(&pre_dir).expect("mkdir preseeded");
        let logger = Arc::new(RequestLogger::new(&pre_dir));
        let book = Arc::new(BranchBook::new(&pre_dir));
        let task_ledger = Arc::new(TaskLedger::new(&pre_dir));
        let context_store = Arc::new(ContextStore::new(&pre_dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(
            &MoltenConfig::default().acp,
            &pre_dir,
        ));
        let mut pre_cfg = MoltenConfig {
            key: "pre-key".to_string(),
            ..MoltenConfig::default()
        };
        pre_cfg.features.multi_plane = true;
        let pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: pre_dir.clone(),
                exe_path: PathBuf::from("molten"),
                max_live_mcp_sessions: 4,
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
        let pre_fabric = Arc::new(ExecutionFabricRegistry::new());
        pre_fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "preseeded_mem".to_string(),
                mcp_url: "http://127.0.0.1:9/mem/mcp".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            })
            .expect("upsert preseeded endpoint");
        pool.set_execution_fabric(pre_fabric.clone());
        let slot = BackendSlot::from_named_driver(
            "acp",
            &pre_cfg,
            &pre_dir,
            MockDriver::with_session_ids(&["sess-pre"]),
            true,
            Vec::new(),
            None,
            None,
        );
        let pre_engine = TurnEngine::new_with_slots(
            pre_cfg,
            pre_dir,
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            Some(pool),
            trace_recorder,
            logger,
        );
        let _router = build_router(pre_engine);
        assert!(
            pre_fabric.endpoint("preseeded_mem").is_some(),
            "build_router must preserve caller-preseeded in-memory endpoints"
        );
    }

    #[tokio::test]
    async fn wo_03_5_start_server_warns_without_aborting_on_corrupt_dynamic_endpoints() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("mkdir state_dir");
        let db_path = StateDb::open(&state_dir)
            .expect("init state.db")
            .path()
            .to_path_buf();
        let output = std::process::Command::new("sqlite3")
            .arg(&db_path)
            .arg("INSERT INTO fabric_endpoints (plane_id, spec_json, updated_at) VALUES ('broken_plane', '{not-valid-json', 1);")
            .output()
            .expect("run sqlite3 cli");
        assert!(
            output.status.success(),
            "sqlite3 failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );

        let (mut server, warnings) = start_server(
            test_claude_server_config(),
            state_dir,
            PathBuf::from("molten"),
            HashMap::new(),
        )
        .await
        .expect("start_server must not abort on corrupt fabric_endpoints row");
        assert!(
            warnings
                .iter()
                .any(|w| w.contains("failed to load persisted execution fabric state")),
            "expected fabric load warning, got: {warnings:?}"
        );
        server.stop().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_5_dual_local_slots_isolate_known_sessions_across_restart() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let log_path = tmp.path().join("slots.log");
        let script_path = tmp.path().join("fake-slot-cli.sh");
        let script = r#"#!/bin/sh
MODEL=""
FLAG=""
SID=""
PREV=""
for a in "$@"; do
  case "$PREV" in
    --model) MODEL="$a" ;;
    --session-id) FLAG="--session-id"; SID="$a" ;;
    --resume) FLAG="--resume"; SID="$a" ;;
  esac
  PREV="$a"
done
PROMPT="$(tr '\r\n' '  ')"
printf 'MODEL=%s FLAG=%s SID=%s PROMPT=%s\n' "$MODEL" "$FLAG" "$SID" "$PROMPT" >> "$SLOT_TEST_LOG"
printf '%s\n' '{"type":"result","result":"slot-reply-ok","is_error":false}'
"#;
        fs::write(&script_path, script).expect("write fake slot script");
        let mut perms = fs::metadata(&script_path).expect("metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script_path, perms).expect("chmod fake slot script");

        let mut cfg = test_claude_server_config();
        cfg.claude.bin = script_path.to_string_lossy().into_owned();
        cfg.qoder.bin = script_path.to_string_lossy().into_owned();
        cfg.reasoning_slots = vec![
            molten_core::config::ReasoningSlotSpec {
                id: "slot-claude-a".to_string(),
                mode: ReasoningSlotMode::Local,
                kind: "claude-code".to_string(),
                ..Default::default()
            },
            molten_core::config::ReasoningSlotSpec {
                id: "slot-qoder-b".to_string(),
                mode: ReasoningSlotMode::Local,
                kind: "qoder".to_string(),
                ..Default::default()
            },
        ];
        let extra_env = HashMap::from([(
            "SLOT_TEST_LOG".to_string(),
            log_path.to_string_lossy().into_owned(),
        )]);
        let client = test_http_client();
        let key = cfg.key.clone();

        let (mut server1, _warnings) = start_server(
            cfg.clone(),
            state_dir.clone(),
            PathBuf::from("molten"),
            extra_env.clone(),
        )
        .await
        .expect("start_server 1");
        let base1 = format!("http://127.0.0.1:{}", server1.addr.port());

        let r1a = client
            .post(format!("{base1}/v1/chat/completions"))
            .bearer_auth(&key)
            .json(&json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "messages": [{ "role": "user", "content": "anchor-claude-a-9001" }]
            }))
            .send()
            .await
            .expect("turn 1 claude");
        assert_eq!(r1a.status(), StatusCode::OK);
        let sid_a = r1a
            .headers()
            .get(MOLTEN_SESSION_HEADER)
            .and_then(|v| v.to_str().ok())
            .expect("sid_a header")
            .to_string();

        let r1q = client
            .post(format!("{base1}/v1/chat/completions"))
            .bearer_auth(&key)
            .json(&json!({
                "model": "ultimate",
                "stream": false,
                "messages": [{ "role": "user", "content": "anchor-qoder-b-9002" }]
            }))
            .send()
            .await
            .expect("turn 1 qoder");
        assert_eq!(r1q.status(), StatusCode::OK);
        let sid_q = r1q
            .headers()
            .get(MOLTEN_SESSION_HEADER)
            .and_then(|v| v.to_str().ok())
            .expect("sid_q header")
            .to_string();

        server1.stop().await;

        assert!(!state_dir.join("claude-known-sessions.json").exists());
        assert!(!state_dir.join("claude-known-sessions-qoder.json").exists());
        for entry in fs::read_dir(&state_dir).expect("read state_dir") {
            let path = entry.expect("dir entry").path();
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            assert!(
                !name.starts_with("claude-known-sessions--"),
                "legacy known-sessions json must not be created: {name}"
            );
        }

        let db = StateDb::open(&state_dir).expect("open state.db");
        let claude_sessions = db
            .load_driver_known_sessions("claude::slot-claude-a")
            .expect("load claude slot sessions");
        let qoder_sessions = db
            .load_driver_known_sessions("qoder::slot-qoder-b")
            .expect("load qoder slot sessions");
        assert_eq!(claude_sessions.len(), 1, "expected 1 claude slot session");
        assert_eq!(qoder_sessions.len(), 1, "expected 1 qoder slot session");
        assert_ne!(claude_sessions, qoder_sessions);

        // Simulate single-slot invalidation on slot-claude-a only.
        db.replace_driver_known_sessions(
            "claude::slot-claude-a",
            &std::collections::BTreeSet::new(),
        )
        .expect("clear slot-claude-a sessions");

        let (mut server2, _warnings2) =
            start_server(cfg, state_dir, PathBuf::from("molten"), extra_env)
                .await
                .expect("start_server 2");
        let base2 = format!("http://127.0.0.1:{}", server2.addr.port());

        let r2a = client
            .post(format!("{base2}/v1/chat/completions"))
            .bearer_auth(&key)
            .header(MOLTEN_SESSION_HEADER, &sid_a)
            .json(&json!({
                "model": "claude-sonnet-4-6",
                "stream": false,
                "messages": [{ "role": "user", "content": "followup-claude-a" }]
            }))
            .send()
            .await
            .expect("turn 2 claude");
        assert_eq!(r2a.status(), StatusCode::OK);

        let r2q = client
            .post(format!("{base2}/v1/chat/completions"))
            .bearer_auth(&key)
            .header(MOLTEN_SESSION_HEADER, &sid_q)
            .json(&json!({
                "model": "ultimate",
                "stream": false,
                "messages": [{ "role": "user", "content": "followup-qoder-b" }]
            }))
            .send()
            .await
            .expect("turn 2 qoder");
        assert_eq!(r2q.status(), StatusCode::OK);

        server2.stop().await;

        let log = fs::read_to_string(&log_path).expect("read slots log");
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 4, "log={log}");
        assert!(
            lines[2].contains("MODEL=claude-sonnet-4-6")
                && lines[2].contains("FLAG=--session-id")
                && lines[2].contains("anchor-claude-a-9001")
                && lines[2].contains("followup-claude-a"),
            "invalidated claude slot must rebuild with full history replay: {}",
            lines[2]
        );
        assert!(
            lines[3].contains("MODEL=ultimate")
                && lines[3].contains("FLAG=--resume")
                && lines[3].contains("followup-qoder-b"),
            "unaffected qoder slot must resume persisted CLI session: {}",
            lines[3]
        );
    }

    #[tokio::test]
    async fn wo_03_5_inflight_call_visible_across_unified_mcp_and_rest() {
        #[derive(Clone)]
        struct BlockingPlaneState {
            entered: Arc<Mutex<Option<oneshot::Sender<()>>>>,
            release: Arc<tokio::sync::Mutex<Option<oneshot::Receiver<()>>>>,
        }

        async fn blocking_plane_handler(
            State(state): State<BlockingPlaneState>,
            axum::Json(payload): axum::Json<Value>,
        ) -> axum::Json<Value> {
            let id = payload.get("id").cloned().unwrap_or(Value::Null);
            let method = payload["method"].as_str().unwrap_or("");
            let result = match method {
                "tools/list" => json!({
                    "tools": [{
                        "name": "SlowOp",
                        "inputSchema": { "type": "object", "properties": {} }
                    }]
                }),
                "tools/call" => {
                    if let Some(tx) = state.entered.lock().expect("lock entered").take() {
                        let _ = tx.send(());
                    }
                    let rx = state.release.lock().await.take();
                    if let Some(rx) = rx {
                        let _ = rx.await;
                    }
                    json!({
                        "content": [{ "type": "text", "text": "slow-op-done" }],
                        "isError": false
                    })
                }
                _ => json!({}),
            };
            axum::Json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
        }

        let (entered_tx, entered_rx) = oneshot::channel::<()>();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let blocking_state = BlockingPlaneState {
            entered: Arc::new(Mutex::new(Some(entered_tx))),
            release: Arc::new(tokio::sync::Mutex::new(Some(release_rx))),
        };
        let app = Router::new()
            .route("/mcp", post(blocking_plane_handler))
            .with_state(blocking_state);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind blocking plane");
        let plane_addr = listener.local_addr().expect("blocking plane addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let mut cfg = test_claude_server_config();
        cfg.plane_endpoints = vec![PlaneEndpointSpec {
            plane_id: "exec_c".to_string(),
            mcp_url: format!("http://{plane_addr}/mcp"),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        }];
        let (mut server, _warnings) =
            start_server(cfg, state_dir, PathBuf::from("molten"), HashMap::new())
                .await
                .expect("start_server");
        let base_url = format!("http://127.0.0.1:{}", server.addr.port());
        let client = test_http_client();
        let key = "router-test-secret".to_string();
        let sid = "sess-inflight";
        server
            .engine
            .book
            .ensure_external_session(Some(sid), "inflight-test");

        let call_client = client.clone();
        let call_url = format!("{base_url}/v1/mcp");
        let call_key = key.clone();
        let call_task = tokio::spawn(async move {
            post_jsonrpc(
                &call_client,
                &call_url,
                &call_key,
                &[],
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "molten_call",
                        "arguments": {
                            "tool": "SlowOp",
                            "plane": "exec_c",
                            "session_id": "sess-inflight",
                            "arguments": {}
                        }
                    }
                }),
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("blocking plane call did not start in time")
            .expect("entered channel closed");

        let rest_planes: Value = client
            .get(format!("{base_url}/v1/planes"))
            .bearer_auth(&key)
            .send()
            .await
            .expect("GET /v1/planes")
            .json()
            .await
            .expect("planes json");
        let rest_plane = rest_planes["planes"]
            .as_array()
            .expect("planes array")
            .iter()
            .find(|p| p["id"] == json!("exec_c"))
            .expect("exec_c in REST /v1/planes");
        assert_eq!(rest_plane["inflightCalls"], json!(1));
        assert_eq!(rest_plane["harnessState"], json!("busy"));

        let (_, mcp_planes_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "molten_plane_list", "arguments": {} }
            }),
        )
        .await;
        let mcp_plane = mcp_planes_body["result"]["structuredContent"]["planes"]
            .as_array()
            .expect("mcp planes array")
            .iter()
            .find(|p| p["id"] == json!("exec_c"))
            .expect("exec_c in MCP molten_plane_list");
        assert_eq!(
            mcp_plane["harnessState"]["inflightCalls"],
            rest_plane["inflightCalls"]
        );
        assert_eq!(
            mcp_plane["harnessState"]["phase"],
            rest_plane["harnessState"]
        );

        let rest_sessions: Value = client
            .get(format!("{base_url}/v1/sessions"))
            .bearer_auth(&key)
            .send()
            .await
            .expect("GET /v1/sessions")
            .json()
            .await
            .expect("sessions json");
        let rest_sess = rest_sessions["sessions"]
            .as_array()
            .expect("sessions array")
            .iter()
            .find(|s| s["sessionId"] == json!(sid))
            .expect("sess-inflight in REST /v1/sessions");
        assert_eq!(rest_sess["phase"], json!("executing_remote"));
        assert_eq!(rest_sess["activeCalls"], json!(["SlowOp"]));

        let (_, mcp_sessions_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "molten_session_list", "arguments": {} }
            }),
        )
        .await;
        let mcp_sess = mcp_sessions_body["result"]["structuredContent"]["sessions"]
            .as_array()
            .expect("mcp sessions array")
            .iter()
            .find(|s| s["sessionId"] == json!(sid))
            .expect("sess-inflight in MCP molten_session_list");
        assert_eq!(mcp_sess["phase"], rest_sess["phase"]);
        assert_eq!(mcp_sess["activeCalls"], rest_sess["activeCalls"]);

        let _ = release_tx.send(());
        let (call_status, call_body) = call_task.await.expect("join call task");
        assert_eq!(call_status, StatusCode::OK);
        assert_eq!(call_body["result"]["isError"], json!(false));

        let rest_planes_after: Value = client
            .get(format!("{base_url}/v1/planes"))
            .bearer_auth(&key)
            .send()
            .await
            .expect("GET /v1/planes after")
            .json()
            .await
            .expect("planes json after");
        let rest_plane_after = rest_planes_after["planes"]
            .as_array()
            .expect("planes array")
            .iter()
            .find(|p| p["id"] == json!("exec_c"))
            .expect("exec_c after");
        assert_eq!(rest_plane_after["inflightCalls"], json!(0));

        let rest_events: Value = client
            .get(format!("{base_url}/v1/sessions/{sid}/events?since_seq=0"))
            .bearer_auth(&key)
            .send()
            .await
            .expect("GET events")
            .json()
            .await
            .expect("events json");
        let (_, mcp_sync_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": { "session_id": sid, "since_seq": 0 }
                }
            }),
        )
        .await;
        let mcp_sync = &mcp_sync_body["result"]["structuredContent"];
        assert_eq!(rest_events["latestSeq"], mcp_sync["latestSeq"]);
        assert_eq!(rest_events["events"], mcp_sync["events"]);
        assert!(
            rest_events["events"]
                .as_array()
                .expect("events array")
                .iter()
                .any(|e| e["toolName"] == json!("SlowOp")),
            "events={rest_events}"
        );

        server.stop().await;
    }

    #[tokio::test]
    async fn wo_03_5_restart_restores_vault_dynamic_plane_and_ssh_token() {
        const SECRET: &str = "sk-live-1234567890abcdef";
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let off_dir = tmp.path().join("vault-off");
        let key_dir = tmp.path().join("keys");
        fs::create_dir_all(&state_dir).expect("mkdir state_dir");
        fs::create_dir_all(&off_dir).expect("mkdir off_dir");
        fs::create_dir_all(&key_dir).expect("mkdir key_dir");

        // Explicit vault_redaction = false must not auto-mount a persistent vault or create vault.key.
        let mut off_cfg = MoltenConfig::default();
        off_cfg.features.vault_redaction = false;
        let off_h = spawn_router_harness_in_dir(off_dir.clone(), off_cfg, &["sess-off"]).await;
        assert!(off_h.engine.vault_store().is_none());
        assert!(
            !off_dir.join("vault.key").exists(),
            "vault.key must not be created when vault_redaction is false"
        );
        drop(off_h);

        let priv_path = key_dir.join("id_ed25519");
        let pub_path = key_dir.join("id_ed25519.pub");
        let priv_str = priv_path.to_string_lossy().into_owned();
        let keygen = std::process::Command::new("ssh-keygen")
            .args([
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-C",
                "restart-test",
                "-f",
                &priv_str,
            ])
            .output()
            .expect("generate test ed25519 keypair");
        assert!(
            keygen.status.success(),
            "ssh-keygen failed: {}",
            String::from_utf8_lossy(&keygen.stderr)
        );
        let pub_line = fs::read_to_string(&pub_path).expect("read test pubkey");
        fs::write(state_dir.join("authorized_keys"), pub_line).expect("write authorized_keys");

        let (remote_url, calls, fake_plane_shutdown) = spawn_closable_fake_plane_endpoint().await;
        let mut cfg = MoltenConfig::default();
        cfg.features.multi_plane = true;
        cfg.features.vault_redaction = true;

        let h1 = spawn_router_harness_in_dir(state_dir.clone(), cfg.clone(), &["sess-r1"]).await;
        assert!(
            h1.engine.vault_store().is_some(),
            "vault_redaction=true must attach persistent vault store"
        );
        let vault_key_path = state_dir.join("vault.key");
        assert!(vault_key_path.is_file(), "vault.key must be persisted");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&vault_key_path)
                .expect("vault.key metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "vault.key mode must be 0600");
        }

        let chal_body: Value = h1
            .client
            .post(format!("{}/v1/auth/ssh/challenge", h1.base_url))
            .send()
            .await
            .expect("POST /v1/auth/ssh/challenge")
            .json()
            .await
            .expect("challenge json");
        let challenge_id = chal_body["challengeId"].as_str().expect("challengeId");
        let challenge = chal_body["challenge"].as_str().expect("challenge");
        let signature =
            molten_core::ssh_auth::sign_challenge_with_ssh_keygen(challenge, Some(&priv_str))
                .expect("sign challenge");
        let verify_res = h1
            .client
            .post(format!("{}/v1/auth/ssh/verify", h1.base_url))
            .json(&json!({
                "challengeId": challenge_id,
                "signature": signature
            }))
            .send()
            .await
            .expect("POST /v1/auth/ssh/verify");
        assert_eq!(verify_res.status(), StatusCode::OK);
        let verify_body: Value = verify_res.json().await.expect("verify json");
        let ssh_token = verify_body["token"]
            .as_str()
            .expect("issued ssh token")
            .to_string();
        assert_ne!(ssh_token, h1.key);

        let (upsert_status, upsert_body) = post_jsonrpc(
            &h1.client,
            &format!("{}/v1/mcp", h1.base_url),
            &ssh_token,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_plane_upsert",
                    "arguments": {
                        "id": "exec_c",
                        "description": "Restart persisted vault plane",
                        "endpoint_url": remote_url
                    }
                }
            }),
        )
        .await;
        assert_eq!(upsert_status, StatusCode::OK);
        assert_eq!(upsert_body["result"]["isError"], json!(false));

        assert_eq!(
            h1.engine
                .book
                .ensure_external_session(Some("sess-full-restart"), "full-restart"),
            "sess-full-restart"
        );
        let (bind_status, bind_body) = post_jsonrpc(
            &h1.client,
            &format!("{}/v1/mcp", h1.base_url),
            &ssh_token,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_bind_planes",
                    "arguments": {
                        "session_id": "sess-full-restart",
                        "planes": ["exec_c"]
                    }
                }
            }),
        )
        .await;
        assert_eq!(bind_status, StatusCode::OK);
        assert_eq!(bind_body["result"]["isError"], json!(false));

        let (leak_status, leak_body) = post_jsonrpc(
            &h1.client,
            &format!("{}/v1/planes/exec_c/mcp", h1.base_url),
            &ssh_token,
            &[("x-molten-session", "sess-full-restart")],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "LeakSecret", "arguments": {} }
            }),
        )
        .await;
        assert_eq!(leak_status, StatusCode::OK);
        assert_eq!(leak_body["result"]["isError"], json!(false));
        let leak_text = leak_body["result"]["content"][0]["text"]
            .as_str()
            .expect("LeakSecret text");
        assert!(
            leak_text.starts_with("secret=$MOLTEN_VAULT_"),
            "unexpected scrubbed text: {leak_text}"
        );
        assert!(
            !leak_text.contains(SECRET),
            "scrubbed response leaked plaintext secret: {leak_text}"
        );
        let handle = leak_text.trim_start_matches("secret=").to_string();

        assert!(!state_dir.join("dynamic_endpoints.json").exists());
        assert!(!state_dir.join("plane_catalogs.json").exists());
        assert!(!state_dir.join("ssh_issued_tokens.json").exists());

        // Drop instance 1 and rebuild instance 2 purely from persisted state_dir.
        drop(h1);

        let h2 = spawn_router_harness_in_dir(state_dir.clone(), cfg, &["sess-r2"]).await;
        let whoami_res = h2
            .client
            .get(format!("{}/v1/auth/whoami", h2.base_url))
            .bearer_auth(&ssh_token)
            .send()
            .await
            .expect("GET /v1/auth/whoami after restart");
        assert_eq!(
            whoami_res.status(),
            StatusCode::OK,
            "persisted SSH token must remain valid after restart"
        );

        let planes_body: Value = h2
            .client
            .get(format!("{}/v1/planes", h2.base_url))
            .bearer_auth(&ssh_token)
            .send()
            .await
            .expect("GET /v1/planes after restart")
            .json()
            .await
            .expect("planes json after restart");
        let exec_c = planes_body["planes"]
            .as_array()
            .expect("planes array")
            .iter()
            .find(|p| p["id"] == json!("exec_c"))
            .expect("exec_c must be restored from state.db");
        assert_eq!(exec_c["endpointUrl"], json!(remote_url));

        let (echo_status, echo_body) = post_jsonrpc(
            &h2.client,
            &format!("{}/v1/mcp", h2.base_url),
            &ssh_token,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "tool": "Echo",
                        "plane": "exec_c",
                        "session_id": "sess-full-restart",
                        "arguments": { "payload": handle }
                    }
                }
            }),
        )
        .await;
        assert_eq!(echo_status, StatusCode::OK);
        assert_eq!(
            echo_body["result"]["isError"],
            json!(false),
            "echo failed: {echo_body}"
        );
        let echo_text = echo_body["result"]["content"][0]["text"]
            .as_str()
            .expect("Echo text");
        assert!(
            echo_text.contains(&handle),
            "response must keep vault handle: {echo_text}"
        );
        assert!(
            !echo_text.contains(SECRET),
            "response must not leak secret: {echo_text}"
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
            "plane C must receive rehydrated plaintext secret after restart"
        );

        drop(h2);
        let _ = fake_plane_shutdown.send(());
    }

    #[cfg(unix)]
    fn write_fake_acp_script(dir: &Path, log_path: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let script_path = dir.join("fake-acp-cli.sh");
        let log_escaped = log_path.to_string_lossy().replace('\'', "'\"'\"'");
        let script = format!(
            r#"#!/bin/sh
LOG='{log_escaped}'
printf 'ARGV=%s\n' "$*" >> "$LOG"
while IFS= read -r line; do
  printf 'REQ=%s\n' "$line" >> "$LOG"
  id="$(printf '%s\n' "$line" | sed -nE 's/.*"id"[[:space:]]*:[[:space:]]*([0-9]+).*/\1/p')"
  [ -n "$id" ] || continue
  case "$line" in
    *'"method":"initialize"'*)
      printf '{{"jsonrpc":"2.0","id":%s,"result":{{"protocolVersion":1,"agentCapabilities":{{"sessionCapabilities":{{}}}}}}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"fake-acp-sess-1","models":{{"availableModels":[{{"modelId":"fake-model","name":"Fake Model"}}]}}}}}}\n' "$id"
      ;;
    *)
      printf '{{"jsonrpc":"2.0","id":%s,"result":{{}}}}\n' "$id"
      ;;
  esac
done
"#
        );
        fs::write(&script_path, script).expect("write fake acp script");
        let mut perms = fs::metadata(&script_path).expect("metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script_path, perms).expect("chmod fake acp script");
        script_path
    }

    async fn spawn_router_harness_with_engine_override(
        backing_dir: PathBuf,
        engine_dir: PathBuf,
        mut cfg: MoltenConfig,
        mount_vault_in_build_router: bool,
    ) -> RouterTestHarness {
        let target_vault_redaction = cfg.features.vault_redaction;
        cfg.key = "router-test-secret".to_string();
        cfg.acp.mcp_ready_wait_ms = Some(0);
        cfg.acp.mcp_ready_retries = 0;
        cfg.min_interval_ms = 0;
        cfg.jitter_ms = 0;
        if mount_vault_in_build_router {
            cfg.features.vault_redaction = false;
        }

        let logger = Arc::new(RequestLogger::new(&backing_dir));
        let book = Arc::new(BranchBook::new(&backing_dir));
        let task_ledger = Arc::new(TaskLedger::new(&backing_dir));
        let context_store = Arc::new(ContextStore::new(&backing_dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &backing_dir));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: backing_dir.clone(),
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

        let driver = MockDriver::with_session_ids(&[]);
        let slot = BackendSlot::from_named_driver(
            "acp",
            &cfg,
            &backing_dir,
            driver.clone(),
            true,
            Vec::new(),
            None,
            None,
        );
        let key = cfg.key.clone();
        let has_state_dir = !engine_dir.as_os_str().is_empty();
        let engine = TurnEngine::new_with_slots(
            cfg,
            engine_dir,
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            trace_recorder,
            logger,
        );
        if mount_vault_in_build_router {
            assert!(
                engine.vault_store().is_none(),
                "precondition: vault must be initialized by resolve_router_vault"
            );
            let resolved = resolve_router_vault(&engine, target_vault_redaction, has_state_dir);
            assert_eq!(resolved.is_some(), target_vault_redaction);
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

        RouterTestHarness {
            _tmp: None,
            base_url: format!("http://127.0.0.1:{}", addr.port()),
            key,
            client: test_http_client(),
            driver,
            engine,
            shutdown_tx: Some(shutdown_tx),
        }
    }

    #[tokio::test]
    async fn wo_03_5_build_router_loads_catalog_only_state_and_handles_persistence_errors() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let tmp = TempDir::new().expect("tempdir");

            // 1a. plane_catalogs populated while fabric_endpoints is empty (with static endpoint + url meta).
            let cat_dir = tmp.path().join("cat_only");
            fs::create_dir_all(&cat_dir).expect("mkdir cat_only");
            let cat_url = "http://127.0.0.1:9/cat/mcp";
            let cat_tools = vec![json!({
                "name": "CatalogOnlyTool",
                "inputSchema": { "type": "object", "properties": {} }
            })];
            let db = StateDb::open(&cat_dir).expect("open cat_only db");
            db.save_plane_catalog("exec_cat_only", &cat_tools)
                .expect("save plane catalog");
            db.save_ssh_endpoint_catalog(
                "__molten_plane_url__:exec_cat_only",
                &[json!({ "mcpUrl": cat_url })],
            )
            .expect("save plane catalog url meta");
            assert!(db.load_fabric_endpoints().expect("load endpoints").is_empty());
            drop(db);

            let mut cat_cfg = MoltenConfig {
                plane_endpoints: vec![PlaneEndpointSpec {
                    plane_id: "exec_cat_only".to_string(),
                    mcp_url: cat_url.to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                }],
                ..MoltenConfig::default()
            };
            cat_cfg.features.multi_plane = true;
            let h = spawn_router_harness_in_dir(cat_dir, cat_cfg, &[]).await;
            let planes_body: Value = h
                .client
                .get(format!("{}/v1/planes", h.base_url))
                .bearer_auth(&h.key)
                .send()
                .await
                .expect("GET /v1/planes")
                .json()
                .await
                .expect("planes json");
            let cat_plane = planes_body["planes"]
                .as_array()
                .expect("planes array")
                .iter()
                .find(|p| p["id"] == json!("exec_cat_only"))
                .expect("exec_cat_only present");
            assert_eq!(cat_plane["cachedToolCount"], json!(1));
            let (list_status, list_body) = post_jsonrpc(
                &h.client,
                &format!("{}/v1/planes/exec_cat_only/mcp", h.base_url),
                &h.key,
                &[],
                json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
            )
            .await;
            assert_eq!(list_status, StatusCode::OK);
            let tool_names: Vec<&str> = list_body["result"]["tools"]
                .as_array()
                .expect("tools array")
                .iter()
                .filter_map(|t| t["name"].as_str())
                .collect();
            assert!(
                tool_names.contains(&"CatalogOnlyTool"),
                "tool_names={tool_names:?}"
            );
            drop(h);

            // 1b. Pure plane_catalogs row without any endpoint or url metadata still triggers load_persisted_state.
            let orphan_dir = tmp.path().join("orphan_cat");
            fs::create_dir_all(&orphan_dir).expect("mkdir orphan_cat");
            let orphan_tools = vec![json!({
                "name": "OrphanCatalogTool",
                "inputSchema": { "type": "object", "properties": {} }
            })];
            let db = StateDb::open(&orphan_dir).expect("open orphan_cat db");
            db.save_plane_catalog("orphan_cat", &orphan_tools)
                .expect("save orphan catalog");
            drop(db);
            let mut orphan_cfg = MoltenConfig::default();
            orphan_cfg.features.multi_plane = true;
            let h = spawn_router_harness_in_dir(orphan_dir, orphan_cfg, &[]).await;
            let fabric = h
                .engine
                .mcp_pool
                .as_ref()
                .expect("mcp_pool")
                .execution_fabric()
                .expect("execution_fabric");
            let orphan_names: Vec<String> = fabric
                .plane_tools("orphan_cat")
                .into_iter()
                .filter_map(|t| t["name"].as_str().map(str::to_string))
                .collect();
            assert_eq!(orphan_names, vec!["OrphanCatalogTool".to_string()]);
            drop(h);

            // 2. Corrupt state.db file (invalid SQLite magic) degrades cleanly without overwriting the file.
            let bad_db_backing = tmp.path().join("bad_db_backing");
            let bad_db_dir = tmp.path().join("bad_db");
            fs::create_dir_all(&bad_db_backing).expect("mkdir bad_db_backing");
            fs::create_dir_all(&bad_db_dir).expect("mkdir bad_db");
            let bad_db_bytes = b"not-a-sqlite-database";
            let bad_db_path = state_db_path(&bad_db_dir);
            fs::write(&bad_db_path, bad_db_bytes).expect("write corrupt state.db");
            let mut bad_db_cfg = MoltenConfig {
                plane_endpoints: vec![PlaneEndpointSpec {
                    plane_id: "exec_static_bad_db".to_string(),
                    mcp_url: "http://127.0.0.1:9/bad-db/mcp".to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                }],
                ..MoltenConfig::default()
            };
            bad_db_cfg.features.multi_plane = true;
            let h = spawn_router_harness_with_engine_override(
                bad_db_backing,
                bad_db_dir,
                bad_db_cfg,
                false,
            )
            .await;
            assert_eq!(
                h.client
                    .get(format!("{}/health", h.base_url))
                    .send()
                    .await
                    .expect("GET /health")
                    .status(),
                StatusCode::OK
            );
            let planes_body: Value = h
                .client
                .get(format!("{}/v1/planes", h.base_url))
                .bearer_auth(&h.key)
                .send()
                .await
                .expect("GET /v1/planes")
                .json()
                .await
                .expect("planes json");
            let bad_db_planes = planes_body["planes"].as_array().expect("planes array");
            assert_eq!(bad_db_planes.len(), 1);
            assert_eq!(bad_db_planes[0]["id"], json!("exec_static_bad_db"));
            assert_eq!(bad_db_planes[0]["cachedToolCount"], json!(0));
            assert_eq!(
                fs::read(&bad_db_path).expect("read corrupt state.db"),
                bad_db_bytes
            );
            drop(h);

            // 3. Corrupt fabric_endpoints JSON short-circuits inspection and does not load sibling catalog.
            let bad_ep_dir = tmp.path().join("bad_ep");
            fs::create_dir_all(&bad_ep_dir).expect("mkdir bad_ep");
            let bad_ep_url = "http://127.0.0.1:9/bad-ep/mcp";
            let db = StateDb::open(&bad_ep_dir).expect("open bad_ep db");
            db.save_plane_catalog(
                "exec_static_bad_ep",
                &[json!({ "name": "ShouldNotLoad", "inputSchema": { "type": "object" } })],
            )
            .expect("save catalog");
            db.save_ssh_endpoint_catalog(
                "__molten_plane_url__:exec_static_bad_ep",
                &[json!({ "mcpUrl": bad_ep_url })],
            )
            .expect("save url meta");
            let db_path = db.path().to_path_buf();
            drop(db);
            let status = std::process::Command::new("sqlite3")
                .arg(&db_path)
                .arg("INSERT INTO fabric_endpoints (plane_id, spec_json, updated_at) VALUES ('broken_ep', '{not-valid-json', 1);")
                .status()
                .expect("run sqlite3");
            assert!(status.success(), "sqlite3 failed: {status}");
            let mut bad_ep_cfg = MoltenConfig {
                plane_endpoints: vec![PlaneEndpointSpec {
                    plane_id: "exec_static_bad_ep".to_string(),
                    mcp_url: bad_ep_url.to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                }],
                ..MoltenConfig::default()
            };
            bad_ep_cfg.features.multi_plane = true;
            let h = spawn_router_harness_in_dir(bad_ep_dir, bad_ep_cfg, &[]).await;
            assert_eq!(
                h.client
                    .get(format!("{}/health", h.base_url))
                    .send()
                    .await
                    .expect("GET /health")
                    .status(),
                StatusCode::OK
            );
            let planes_body: Value = h
                .client
                .get(format!("{}/v1/planes", h.base_url))
                .bearer_auth(&h.key)
                .send()
                .await
                .expect("GET /v1/planes")
                .json()
                .await
                .expect("planes json");
            let bad_ep_planes = planes_body["planes"].as_array().expect("planes array");
            assert_eq!(bad_ep_planes.len(), 1);
            assert_eq!(bad_ep_planes[0]["id"], json!("exec_static_bad_ep"));
            assert_eq!(bad_ep_planes[0]["cachedToolCount"], json!(0));
            drop(h);

            // 4. Corrupt plane_catalogs JSON with empty fabric_endpoints degrades cleanly.
            let bad_cat_dir = tmp.path().join("bad_cat");
            fs::create_dir_all(&bad_cat_dir).expect("mkdir bad_cat");
            let bad_cat_url = "http://127.0.0.1:9/bad-cat/mcp";
            let db = StateDb::open(&bad_cat_dir).expect("open bad_cat db");
            db.save_ssh_endpoint_catalog(
                "__molten_plane_url__:exec_static_bad_cat",
                &[json!({ "mcpUrl": bad_cat_url })],
            )
            .expect("save url meta");
            let db_path = db.path().to_path_buf();
            drop(db);
            let status = std::process::Command::new("sqlite3")
                .arg(&db_path)
                .arg("INSERT INTO plane_catalogs (catalog_key, kind, tools_json, updated_at) VALUES ('exec_static_bad_cat', 'plane', '{not-valid-json', 1);")
                .status()
                .expect("run sqlite3");
            assert!(status.success(), "sqlite3 failed: {status}");
            let mut bad_cat_cfg = MoltenConfig {
                plane_endpoints: vec![PlaneEndpointSpec {
                    plane_id: "exec_static_bad_cat".to_string(),
                    mcp_url: bad_cat_url.to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                }],
                ..MoltenConfig::default()
            };
            bad_cat_cfg.features.multi_plane = true;
            let h = spawn_router_harness_in_dir(bad_cat_dir, bad_cat_cfg, &[]).await;
            assert_eq!(
                h.client
                    .get(format!("{}/health", h.base_url))
                    .send()
                    .await
                    .expect("GET /health")
                    .status(),
                StatusCode::OK
            );
            let planes_body: Value = h
                .client
                .get(format!("{}/v1/planes", h.base_url))
                .bearer_auth(&h.key)
                .send()
                .await
                .expect("GET /v1/planes")
                .json()
                .await
                .expect("planes json");
            let bad_cat_planes = planes_body["planes"].as_array().expect("planes array");
            assert_eq!(bad_cat_planes.len(), 1);
            assert_eq!(bad_cat_planes[0]["id"], json!("exec_static_bad_cat"));
            assert_eq!(bad_cat_planes[0]["cachedToolCount"], json!(0));
            drop(h);

            // 5. Syntactically valid JSON with invalid mcp_url passes inspection but fails load_persisted_state without leaving partial state.
            let bad_load_dir = tmp.path().join("bad_load");
            fs::create_dir_all(&bad_load_dir).expect("mkdir bad_load");
            let atomic_url = "http://127.0.0.1:9/atomic/mcp";
            let db = StateDb::open(&bad_load_dir).expect("open bad_load db");
            db.upsert_fabric_endpoint_tx(
                &PlaneEndpointSpec {
                    plane_id: "exec_good_sibling".to_string(),
                    mcp_url: "http://127.0.0.1:9/sibling/mcp".to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                },
                Some(Some(&[json!({
                    "name": "GoodSiblingTool",
                    "inputSchema": { "type": "object", "properties": {} }
                })])),
            )
            .expect("seed sibling");
            db.save_plane_catalog(
                "exec_static_atomic",
                &[json!({ "name": "AtomicCatTool", "inputSchema": { "type": "object" } })],
            )
            .expect("seed static catalog");
            db.save_ssh_endpoint_catalog(
                "__molten_plane_url__:exec_static_atomic",
                &[json!({ "mcpUrl": atomic_url })],
            )
            .expect("seed url meta");
            let invalid_spec_json = serde_json::to_string(&PlaneEndpointSpec {
                plane_id: "bad_url_plane".to_string(),
                mcp_url: "ftp://invalid.example/mcp".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            })
            .expect("serialize invalid spec");
            let db_path = db.path().to_path_buf();
            drop(db);
            let sql = format!(
                "INSERT INTO fabric_endpoints (plane_id, spec_json, updated_at) VALUES ('bad_url_plane', '{}', 1);",
                invalid_spec_json.replace('\'', "''")
            );
            let status = std::process::Command::new("sqlite3")
                .arg(&db_path)
                .arg(&sql)
                .status()
                .expect("run sqlite3");
            assert!(status.success(), "sqlite3 failed: {status}");
            let mut bad_load_cfg = MoltenConfig {
                plane_endpoints: vec![PlaneEndpointSpec {
                    plane_id: "exec_static_atomic".to_string(),
                    mcp_url: atomic_url.to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                }],
                ..MoltenConfig::default()
            };
            bad_load_cfg.features.multi_plane = true;
            let h = spawn_router_harness_in_dir(bad_load_dir, bad_load_cfg, &[]).await;
            assert_eq!(
                h.client
                    .get(format!("{}/health", h.base_url))
                    .send()
                    .await
                    .expect("GET /health")
                    .status(),
                StatusCode::OK
            );
            let planes_body: Value = h
                .client
                .get(format!("{}/v1/planes", h.base_url))
                .bearer_auth(&h.key)
                .send()
                .await
                .expect("GET /v1/planes")
                .json()
                .await
                .expect("planes json");
            let atomic_planes = planes_body["planes"].as_array().expect("planes array");
            assert_eq!(atomic_planes.len(), 1, "planes={atomic_planes:?}");
            assert_eq!(atomic_planes[0]["id"], json!("exec_static_atomic"));
            assert_eq!(atomic_planes[0]["cachedToolCount"], json!(0));
        })
        .await
        .expect("test timed out");
    }

    #[tokio::test]
    async fn wo_03_5_build_router_empty_dir_memory_vault_and_corrupt_key_fallback() {
        const SECRET: &str = "sk-live-1234567890abcdef";
        tokio::time::timeout(Duration::from_secs(15), async {
            let (remote_url, calls, fake_plane_shutdown) =
                spawn_closable_fake_plane_endpoint().await;

            // A. Empty engine.dir resolves to in-memory SessionVaultStore::new() without creating state.db or vault.key.
            // Serve authenticated_plane_mcp_router directly to avoid triggering cwd state.db creation in ssh_auth/planes.
            let db_existed_before = state_db_path(Path::new("")).exists();
            let key_existed_before = Path::new("vault.key").exists();
            let tmp = TempDir::new().expect("tempdir");
            let mem_backing = tmp.path().join("mem_backing");
            fs::create_dir_all(&mem_backing).expect("mkdir mem_backing");
            let mut mem_cfg = MoltenConfig {
                key: "router-test-secret".to_string(),
                plane_endpoints: vec![PlaneEndpointSpec {
                    plane_id: "exec_mem_vault".to_string(),
                    mcp_url: remote_url.clone(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                }],
                ..MoltenConfig::default()
            };
            mem_cfg.features.multi_plane = true;
            mem_cfg.features.vault_redaction = false;
            let mem_logger = Arc::new(RequestLogger::new(&mem_backing));
            let mem_book = Arc::new(BranchBook::new(&mem_backing));
            let mem_tasks = Arc::new(TaskLedger::new(&mem_backing));
            let mem_ctx = Arc::new(ContextStore::new(&mem_backing, None, None, None));
            let mem_trace = Arc::new(TraceRecorder::from_acp_config(&mem_cfg.acp, &mem_backing));
            let mem_slot = BackendSlot::from_named_driver(
                "acp",
                &mem_cfg,
                &mem_backing,
                MockDriver::with_session_ids(&[]),
                true,
                Vec::new(),
                None,
                None,
            );
            let mem_engine = TurnEngine::new_with_slots(
                mem_cfg.clone(),
                PathBuf::new(),
                vec![mem_slot],
                None,
                mem_book.clone(),
                mem_tasks,
                mem_ctx,
                None,
                mem_trace,
                mem_logger,
            );
            assert!(mem_engine.vault_store().is_none());
            let mem_vault = resolve_router_vault(&mem_engine, true, false)
                .expect("empty dir must resolve to memory vault");
            assert!(mem_engine.vault_store().is_some());
            assert_eq!(
                state_db_path(Path::new("")).exists(),
                db_existed_before,
                "empty engine.dir must not create state.db"
            );
            assert_eq!(
                Path::new("vault.key").exists(),
                key_existed_before,
                "empty engine.dir must not create vault.key"
            );
            let mem_fabric = Arc::new(ExecutionFabricRegistry::new());
            mem_fabric.set_endpoints(mem_cfg.plane_endpoints.clone());
            let mut mem_control_cfg = mem_cfg.clone();
            mem_control_cfg.features.vault_redaction = true;
            let mem_bindings = Arc::new(SessionPlaneBindings::new(&mem_backing));
            let mut mem_control_builder = ControlMcpState::from_config(
                &mem_control_cfg,
                mem_bindings,
                mem_book,
                mem_vault,
                mem_engine.clone(),
            )
            .with_execution_fabric(mem_fabric);
            if let Some(chain) = mem_engine.interceptor_chain() {
                mem_control_builder = mem_control_builder.with_interceptor_chain(chain);
            }
            let mem_router = authenticated_plane_mcp_router(Arc::new(mem_control_builder));
            let mem_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mem");
            let mem_addr = mem_listener.local_addr().expect("mem local_addr");
            let (mem_shut_tx, mem_shut_rx) = oneshot::channel::<()>();
            let mem_join = tokio::spawn(async move {
                let _ = axum::serve(
                    mem_listener,
                    mem_router.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .with_graceful_shutdown(async move {
                    let _ = mem_shut_rx.await;
                })
                .await;
            });
            let mem_client = test_http_client();
            let mem_base = format!("http://127.0.0.1:{}", mem_addr.port());
            let (leak_status, leak_body) = post_jsonrpc(
                &mem_client,
                &format!("{mem_base}/v1/planes/exec_mem_vault/mcp"),
                &mem_cfg.key,
                &[("x-molten-session", "sess-mem-vault")],
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": { "name": "LeakSecret", "arguments": {} }
                }),
            )
            .await;
            assert_eq!(leak_status, StatusCode::OK);
            let leak_text = leak_body["result"]["content"][0]["text"]
                .as_str()
                .expect("LeakSecret text");
            assert!(
                leak_text.starts_with("secret=$MOLTEN_VAULT_"),
                "{leak_text}"
            );
            assert!(!leak_text.contains(SECRET), "{leak_text}");
            let handle = leak_text.trim_start_matches("secret=").to_string();
            let (echo_status, echo_body) = post_jsonrpc(
                &mem_client,
                &format!("{mem_base}/v1/planes/exec_mem_vault/mcp"),
                &mem_cfg.key,
                &[("x-molten-session", "sess-mem-vault")],
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": { "name": "Echo", "arguments": { "payload": handle } }
                }),
            )
            .await;
            assert_eq!(echo_status, StatusCode::OK);
            let echo_text = echo_body["result"]["content"][0]["text"]
                .as_str()
                .expect("Echo text");
            assert!(echo_text.contains(&handle), "{echo_text}");
            assert!(!echo_text.contains(SECRET), "{echo_text}");
            let recorded = calls.lock().unwrap().clone();
            let mem_echo = recorded
                .iter()
                .rev()
                .find(|call| call["name"] == json!("Echo"))
                .expect("Echo call recorded");
            assert_eq!(mem_echo["arguments"]["payload"], json!(SECRET));
            assert_eq!(state_db_path(Path::new("")).exists(), db_existed_before);
            assert_eq!(Path::new("vault.key").exists(), key_existed_before);
            let _ = mem_shut_tx.send(());
            let _ = tokio::time::timeout(Duration::from_secs(2), mem_join).await;

            // B. Corrupt vault.key in state_dir falls back to in-memory vault without overwriting key or creating state.db.
            let bad_vault_backing = tmp.path().join("bad_vault_backing");
            let bad_vault_dir = tmp.path().join("bad_vault");
            fs::create_dir_all(&bad_vault_backing).expect("mkdir bad_vault_backing");
            fs::create_dir_all(&bad_vault_dir).expect("mkdir bad_vault");
            let bad_key_path = bad_vault_dir.join("vault.key");
            let bad_key_bytes = b"bad!!";
            fs::write(&bad_key_path, bad_key_bytes).expect("write corrupt vault.key");
            let mut corrupt_cfg = MoltenConfig {
                plane_endpoints: vec![PlaneEndpointSpec {
                    plane_id: "exec_corrupt_vault".to_string(),
                    mcp_url: remote_url,
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                }],
                ..MoltenConfig::default()
            };
            corrupt_cfg.features.multi_plane = true;
            corrupt_cfg.features.vault_redaction = true;
            let mut resolve_cfg = corrupt_cfg.clone();
            resolve_cfg.features.vault_redaction = false;
            resolve_cfg.key = "router-test-secret".to_string();
            let cv_logger = Arc::new(RequestLogger::new(&bad_vault_backing));
            let cv_book = Arc::new(BranchBook::new(&bad_vault_backing));
            let cv_tasks = Arc::new(TaskLedger::new(&bad_vault_backing));
            let cv_ctx = Arc::new(ContextStore::new(&bad_vault_backing, None, None, None));
            let cv_trace = Arc::new(TraceRecorder::from_acp_config(
                &resolve_cfg.acp,
                &bad_vault_backing,
            ));
            let cv_slot = BackendSlot::from_named_driver(
                "acp",
                &resolve_cfg,
                &bad_vault_backing,
                MockDriver::with_session_ids(&[]),
                true,
                Vec::new(),
                None,
                None,
            );
            let cv_engine = TurnEngine::new_with_slots(
                resolve_cfg,
                bad_vault_dir.clone(),
                vec![cv_slot],
                None,
                cv_book,
                cv_tasks,
                cv_ctx,
                None,
                cv_trace,
                cv_logger,
            );
            assert!(cv_engine.vault_store().is_none());
            assert!(resolve_router_vault(&cv_engine, true, true).is_some());
            assert!(cv_engine.vault_store().is_some());
            assert_eq!(
                fs::read(&bad_key_path).expect("read corrupt vault.key after resolve"),
                bad_key_bytes
            );
            assert!(!state_db_path(&bad_vault_dir).exists());

            let h = spawn_router_harness_with_engine_override(
                bad_vault_backing,
                bad_vault_dir.clone(),
                corrupt_cfg,
                false,
            )
            .await;
            assert!(h.engine.vault_store().is_some());
            assert_eq!(
                fs::read(&bad_key_path).expect("read corrupt vault.key"),
                bad_key_bytes
            );
            let (leak_status, leak_body) = post_jsonrpc(
                &h.client,
                &format!("{}/v1/planes/exec_corrupt_vault/mcp", h.base_url),
                &h.key,
                &[("x-molten-session", "sess-corrupt-vault")],
                json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": { "name": "LeakSecret", "arguments": {} }
                }),
            )
            .await;
            assert_eq!(leak_status, StatusCode::OK);
            let leak_text = leak_body["result"]["content"][0]["text"]
                .as_str()
                .expect("LeakSecret text");
            assert!(
                leak_text.starts_with("secret=$MOLTEN_VAULT_"),
                "{leak_text}"
            );
            assert!(!leak_text.contains(SECRET), "{leak_text}");
            let handle = leak_text.trim_start_matches("secret=").to_string();
            let (echo_status, echo_body) = post_jsonrpc(
                &h.client,
                &format!("{}/v1/planes/exec_corrupt_vault/mcp", h.base_url),
                &h.key,
                &[("x-molten-session", "sess-corrupt-vault")],
                json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": { "name": "Echo", "arguments": { "payload": handle } }
                }),
            )
            .await;
            assert_eq!(echo_status, StatusCode::OK);
            let echo_text = echo_body["result"]["content"][0]["text"]
                .as_str()
                .expect("Echo text");
            assert!(echo_text.contains(&handle), "{echo_text}");
            assert!(!echo_text.contains(SECRET), "{echo_text}");
            drop(h);

            // C. Valid state_dir with vault_store=None lets resolve_router_vault mount persistent vault.key.
            let persist_backing = tmp.path().join("persist_vault_backing");
            let persist_dir = tmp.path().join("persist_vault");
            fs::create_dir_all(&persist_backing).expect("mkdir persist_vault_backing");
            fs::create_dir_all(&persist_dir).expect("mkdir persist_vault");
            let mut persist_cfg = MoltenConfig::default();
            persist_cfg.features.vault_redaction = true;
            let h = spawn_router_harness_with_engine_override(
                persist_backing,
                persist_dir.clone(),
                persist_cfg,
                true,
            )
            .await;
            assert!(h.engine.vault_store().is_some());
            assert!(
                persist_dir.join("vault.key").is_file(),
                "resolve_router_vault must persist vault.key when state_dir is non-empty"
            );
            drop(h);

            // D. vault_redaction=false with vault_store=None returns None and creates no vault.key.
            let off_backing = tmp.path().join("off_vault_backing");
            let off_dir = tmp.path().join("off_vault");
            fs::create_dir_all(&off_backing).expect("mkdir off_vault_backing");
            fs::create_dir_all(&off_dir).expect("mkdir off_vault");
            let mut off_cfg = MoltenConfig::default();
            off_cfg.features.vault_redaction = false;
            let h = spawn_router_harness_with_engine_override(
                off_backing,
                off_dir.clone(),
                off_cfg,
                true,
            )
            .await;
            assert!(h.engine.vault_store().is_none());
            assert!(!off_dir.join("vault.key").exists());
            drop(h);
            let _ = fake_plane_shutdown.send(());
        })
        .await
        .expect("test timed out");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_5_start_server_acp_instantiates_pool_with_ready_wait() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let tmp = TempDir::new().expect("tempdir");
            let state_dir = tmp.path().join("state");
            let ws_dir = tmp.path().join("ws");
            let log_path = tmp.path().join("acp.log");
            fs::create_dir_all(&ws_dir).expect("mkdir ws");
            let fake_bin = write_fake_acp_script(tmp.path(), &log_path);

            let mut cfg = MoltenConfig {
                upstream: "acp".to_string(),
                host: "127.0.0.1".to_string(),
                port: 0,
                key: "router-test-secret".to_string(),
                ..MoltenConfig::default()
            };
            cfg.acp.bin = fake_bin.to_string_lossy().into_owned();
            cfg.acp.subcommand = Some(String::new());
            cfg.acp.args = vec!["--acp-marker".to_string()];
            cfg.acp.mcp_only = false;
            cfg.acp.cwd = Some(ws_dir.to_string_lossy().into_owned());
            cfg.acp.mcp_ready_wait_ms = Some(1234);
            cfg.acp.probe_on_start = false;

            let (mut server, _warnings) =
                start_server(cfg, state_dir, PathBuf::from("molten"), HashMap::new())
                    .await
                    .expect("start_server acp");
            let pool = server.engine.mcp_pool.as_ref().expect("acp mcp_pool");
            let gate = pool.get_health_stats().mcp_ready_gate;
            assert!(gate.enabled);
            assert_eq!(gate.wait_ms, 1234);
            assert_eq!(
                server.engine.driver.as_ref().map(|d| d.kind()),
                Some(UpstreamKind::Acp)
            );
            assert!(server.sweep_join.is_some());
            let log = fs::read_to_string(&log_path).expect("read acp log");
            assert!(log.contains("--acp-marker"), "log={log}");
            assert!(log.contains("\"method\":\"initialize\""), "log={log}");
            server.stop().await;
        })
        .await
        .expect("test timed out");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_5_start_server_dsh_instantiates_pool_with_ready_wait() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let tmp = TempDir::new().expect("tempdir");
            let state_dir = tmp.path().join("state");
            let ws_dir = tmp.path().join("ws");
            let dsh_home = tmp.path().join("dsh-home");
            let log_path = tmp.path().join("dsh.log");
            fs::create_dir_all(&ws_dir).expect("mkdir ws");
            fs::create_dir_all(&dsh_home).expect("mkdir dsh_home");
            let fake_bin = write_fake_acp_script(tmp.path(), &log_path);

            let mut cfg = MoltenConfig {
                upstream: "dsh".to_string(),
                host: "127.0.0.1".to_string(),
                port: 0,
                key: "router-test-secret".to_string(),
                ..MoltenConfig::default()
            };
            cfg.dsh.bin = fake_bin.to_string_lossy().into_owned();
            cfg.dsh.args = vec!["--dsh-marker".to_string()];
            cfg.dsh.mcp_only = false;
            cfg.dsh.cwd = Some(ws_dir.to_string_lossy().into_owned());
            cfg.dsh.home = Some(dsh_home.to_string_lossy().into_owned());
            cfg.dsh.mcp_ready_wait_ms = Some(2345);
            cfg.dsh.probe_on_start = false;

            let (mut server, _warnings) =
                start_server(cfg, state_dir, PathBuf::from("molten"), HashMap::new())
                    .await
                    .expect("start_server dsh");
            let pool = server.engine.mcp_pool.as_ref().expect("dsh mcp_pool");
            let gate = pool.get_health_stats().mcp_ready_gate;
            assert!(gate.enabled);
            assert_eq!(gate.wait_ms, 2345);
            assert_eq!(
                server.engine.driver.as_ref().map(|d| d.kind()),
                Some(UpstreamKind::Dsh)
            );
            assert!(server.sweep_join.is_some());
            let log = fs::read_to_string(&log_path).expect("read dsh log");
            assert!(log.contains("--profile"), "log={log}");
            assert!(log.contains("--patch"), "log={log}");
            assert!(log.contains("--dsh-marker"), "log={log}");
            assert!(log.contains("\"method\":\"initialize\""), "log={log}");
            server.stop().await;
        })
        .await
        .expect("test timed out");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_5_start_server_gemini_api_dsh_secondary_toggles_mcp_pool() {
        tokio::time::timeout(Duration::from_secs(15), async {
            let tmp = TempDir::new().expect("tempdir");
            let state_off = tmp.path().join("state_off");
            let state_on = tmp.path().join("state_on");
            let ws_dir = tmp.path().join("ws");
            let dsh_home = tmp.path().join("dsh-home");
            let log_path = tmp.path().join("dsh-sec.log");
            fs::create_dir_all(&state_off).expect("mkdir state_off");
            fs::create_dir_all(&state_on).expect("mkdir state_on");
            fs::create_dir_all(&ws_dir).expect("mkdir ws");
            fs::create_dir_all(&dsh_home).expect("mkdir dsh_home");
            fs::write(state_off.join("api_key"), "fake-gemini-key").expect("write off api_key");
            fs::write(state_on.join("api_key"), "fake-gemini-key").expect("write on api_key");
            let fake_bin = write_fake_acp_script(tmp.path(), &log_path);

            let mut cfg_off = MoltenConfig {
                upstream: "gemini-api".to_string(),
                host: "127.0.0.1".to_string(),
                port: 0,
                key: "router-test-secret".to_string(),
                ..MoltenConfig::default()
            };
            cfg_off.gemini_api.api_base = "http://127.0.0.1:9/v1beta".to_string();
            cfg_off.dsh.enabled = false;
            assert!(!cfg_off.has_dsh_secondary());

            let (mut server_off, _warnings) =
                start_server(cfg_off, state_off, PathBuf::from("molten"), HashMap::new())
                    .await
                    .expect("start_server gemini-api without dsh secondary");
            assert!(server_off.engine.mcp_pool.is_none());
            assert!(server_off.sweep_join.is_none());
            assert!(server_off.engine.backends.is_empty());
            assert!(server_off.engine.gemini_api.is_some());
            server_off.stop().await;

            let mut cfg_on = MoltenConfig {
                upstream: "gemini-api".to_string(),
                host: "127.0.0.1".to_string(),
                port: 0,
                key: "router-test-secret".to_string(),
                ..MoltenConfig::default()
            };
            cfg_on.gemini_api.api_base = "http://127.0.0.1:9/v1beta".to_string();
            cfg_on.dsh.enabled = true;
            cfg_on.dsh.bin = fake_bin.to_string_lossy().into_owned();
            cfg_on.dsh.args = vec!["--dsh-sec-marker".to_string()];
            cfg_on.dsh.mcp_only = false;
            cfg_on.dsh.cwd = Some(ws_dir.to_string_lossy().into_owned());
            cfg_on.dsh.home = Some(dsh_home.to_string_lossy().into_owned());
            cfg_on.dsh.mcp_ready_wait_ms = Some(3456);
            cfg_on.dsh.probe_on_start = false;
            assert!(cfg_on.has_dsh_secondary());

            let (mut server_on, _warnings) =
                start_server(cfg_on, state_on, PathBuf::from("molten"), HashMap::new())
                    .await
                    .expect("start_server gemini-api with dsh secondary");
            let pool = server_on
                .engine
                .mcp_pool
                .as_ref()
                .expect("dsh secondary must assemble mcp_pool");
            let gate = pool.get_health_stats().mcp_ready_gate;
            assert!(!gate.enabled);
            assert_eq!(gate.wait_ms, 0);
            assert!(server_on.sweep_join.is_some());
            assert!(server_on.engine.gemini_api.is_some());
            assert!(
                server_on
                    .engine
                    .backends
                    .iter()
                    .any(|s| s.id == "dsh" && s.driver.kind() == UpstreamKind::Dsh),
                "expected dsh secondary backend slot"
            );
            let log = fs::read_to_string(&log_path).expect("read dsh secondary log");
            assert!(log.contains("--profile"), "log={log}");
            assert!(log.contains("--patch"), "log={log}");
            assert!(log.contains("--dsh-sec-marker"), "log={log}");
            assert!(log.contains("\"method\":\"initialize\""), "log={log}");
            server_on.stop().await;
        })
        .await
        .expect("test timed out");
    }

    const ROUTER_WARN_BACKING_ENV: &str = "MOLTEN_TEST_ROUTER_WARN_BACKING";
    const ROUTER_WARN_DIR_ENV: &str = "MOLTEN_TEST_ROUTER_WARN_DIR";

    #[test]
    #[ignore]
    fn wo_03_03_5_build_router_persisted_state_warning_helper() {
        let (Some(backing_raw), Some(engine_raw)) = (
            env::var_os(ROUTER_WARN_BACKING_ENV),
            env::var_os(ROUTER_WARN_DIR_ENV),
        ) else {
            return;
        };
        let backing_dir = PathBuf::from(backing_raw);
        let engine_dir = PathBuf::from(engine_raw);
        let mut cfg = MoltenConfig {
            key: "router-test-secret".to_string(),
            ..MoltenConfig::default()
        };
        cfg.features.multi_plane = true;
        cfg.features.vault_redaction = false;
        let logger = Arc::new(RequestLogger::new(&backing_dir));
        let book = Arc::new(BranchBook::new(&backing_dir));
        let task_ledger = Arc::new(TaskLedger::new(&backing_dir));
        let context_store = Arc::new(ContextStore::new(&backing_dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &backing_dir));
        let slot = BackendSlot::from_named_driver(
            "acp",
            &cfg,
            &backing_dir,
            MockDriver::with_session_ids(&[]),
            true,
            Vec::new(),
            None,
            None,
        );
        let engine = TurnEngine::new_with_slots(
            cfg,
            engine_dir,
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            None,
            trace_recorder,
            logger,
        );
        let _router = build_router(engine);
    }

    #[tokio::test]
    async fn wo_03_03_5_build_router_skips_reload_after_inspect_or_open_failure() {
        let tmp = TempDir::new().expect("tempdir");
        let backing_dir = tmp.path().join("backing");
        fs::create_dir_all(&backing_dir).expect("mkdir backing");

        // m1726: StateDb::open failure must not trigger load_persisted_state.
        let bad_db_dir = tmp.path().join("bad_db");
        fs::create_dir_all(&bad_db_dir).expect("mkdir bad_db");
        fs::write(state_db_path(&bad_db_dir), b"not-a-sqlite-database")
            .expect("write corrupt state.db");

        // m1725: load_fabric_endpoints failure must not trigger load_persisted_state.
        let bad_ep_dir = tmp.path().join("bad_ep");
        fs::create_dir_all(&bad_ep_dir).expect("mkdir bad_ep");
        let bad_ep_db_path = StateDb::open(&bad_ep_dir)
            .expect("open bad_ep db")
            .path()
            .to_path_buf();

        // m1724: load_plane_catalogs failure must not trigger load_persisted_state.
        let bad_cat_dir = tmp.path().join("bad_cat");
        fs::create_dir_all(&bad_cat_dir).expect("mkdir bad_cat");
        let bad_cat_db_path = StateDb::open(&bad_cat_dir)
            .expect("open bad_cat db")
            .path()
            .to_path_buf();

        for (db_path, sql) in [
            (
                bad_ep_db_path,
                "INSERT INTO fabric_endpoints (plane_id, spec_json, updated_at) VALUES ('broken_ep', '{not-valid-json', 1);",
            ),
            (
                bad_cat_db_path,
                "INSERT INTO plane_catalogs (catalog_key, kind, tools_json, updated_at) VALUES ('broken_cat', 'plane', '{not-valid-json', 1);",
            ),
        ] {
            let mut cmd = tokio::process::Command::new("sqlite3");
            cmd.arg(&db_path).arg(sql).kill_on_drop(true);
            let out = tokio::time::timeout(Duration::from_secs(3), cmd.output())
                .await
                .expect("sqlite3 timed out")
                .expect("run sqlite3");
            assert!(
                out.status.success(),
                "sqlite3 failed ({}): {}",
                out.status,
                String::from_utf8_lossy(&out.stderr)
            );
        }

        let exe = env::current_exe().expect("current_exe");
        let cases = [
            (
                "bad_db",
                bad_db_dir,
                "failed to open state db",
                [
                    "failed to inspect persisted fabric endpoints",
                    "failed to inspect persisted plane catalogs",
                    "failed to load persisted execution fabric state",
                ],
            ),
            (
                "bad_ep",
                bad_ep_dir,
                "failed to inspect persisted fabric endpoints",
                [
                    "failed to open state db",
                    "failed to inspect persisted plane catalogs",
                    "failed to load persisted execution fabric state",
                ],
            ),
            (
                "bad_cat",
                bad_cat_dir,
                "failed to inspect persisted plane catalogs",
                [
                    "failed to open state db",
                    "failed to inspect persisted fabric endpoints",
                    "failed to load persisted execution fabric state",
                ],
            ),
        ];

        for (name, engine_dir, expected_warning, forbidden_warnings) in cases {
            let mut cmd = tokio::process::Command::new(&exe);
            cmd.args([
                "--exact",
                "router::tests::wo_03_03_5_build_router_persisted_state_warning_helper",
                "--ignored",
                "--nocapture",
            ])
            .env(ROUTER_WARN_BACKING_ENV, &backing_dir)
            .env(ROUTER_WARN_DIR_ENV, &engine_dir)
            .kill_on_drop(true);
            let out = tokio::time::timeout(Duration::from_secs(3), cmd.output())
                .await
                .unwrap_or_else(|_| panic!("{name}: helper timed out"))
                .unwrap_or_else(|err| panic!("{name}: spawn helper failed: {err}"));
            let stdout = String::from_utf8_lossy(&out.stdout);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                out.status.success(),
                "{name}: helper failed ({}): stdout={stdout} stderr={stderr}",
                out.status
            );
            assert!(
                stderr.contains(expected_warning),
                "{name}: expected {expected_warning:?} in stderr, got: {stderr:?}"
            );
            for forbidden in forbidden_warnings {
                assert!(
                    !stderr.contains(forbidden),
                    "{name}: unexpected {forbidden:?} in stderr, got: {stderr:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn non_primary_local_slot_startup_failure_cools_down_without_stopping_server() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let mut cfg = test_claude_server_config();
        cfg.dsh.bin = "/nonexistent/molten-test-missing-node".to_string();
        cfg.dsh.mcp_only = false;
        cfg.reasoning_slots = vec![
            molten_core::config::ReasoningSlotSpec {
                id: "primary-peer".to_string(),
                mode: ReasoningSlotMode::RegisteredPeer,
                kind: "acp".to_string(),
                ..Default::default()
            },
            molten_core::config::ReasoningSlotSpec {
                id: "broken-dsh".to_string(),
                mode: ReasoningSlotMode::Local,
                kind: "dsh".to_string(),
                models: vec!["deepseek-flash".to_string()],
                fallback_slots: vec!["primary-peer".to_string()],
                ..Default::default()
            },
        ];
        let client = test_http_client();
        let (mut server, warnings) = start_server(
            cfg.clone(),
            state_dir,
            PathBuf::from("molten"),
            HashMap::new(),
        )
        .await
        .expect("server must start despite non-primary local slot failure");

        assert!(
            warnings.iter().any(|w| w.contains("broken-dsh")),
            "expected startup warning naming broken-dsh, got: {warnings:?}"
        );

        let base = format!("http://127.0.0.1:{}", server.addr.port());
        let health: Value = client
            .get(format!("{base}/health"))
            .bearer_auth(&cfg.key)
            .send()
            .await
            .expect("GET /health")
            .json()
            .await
            .expect("health json");
        let backends = health["backends"].as_array().expect("backends array");
        let broken = backends
            .iter()
            .find(|b| b["id"] == "broken-dsh")
            .expect("broken-dsh backend listed");
        assert_eq!(broken["cooling"], json!(true));
        let primary = backends
            .iter()
            .find(|b| b["id"] == "primary-peer")
            .expect("primary-peer backend listed");
        assert_eq!(primary["cooling"], json!(false));

        server.stop().await;
    }

    #[tokio::test]
    async fn primary_local_slot_startup_failure_fails_fast_with_slot_id() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let mut cfg = test_claude_server_config();
        cfg.dsh.bin = "/nonexistent/molten-test-missing-node".to_string();
        cfg.dsh.mcp_only = false;
        cfg.reasoning_slots = vec![molten_core::config::ReasoningSlotSpec {
            id: "primary-dsh".to_string(),
            mode: ReasoningSlotMode::Local,
            kind: "dsh".to_string(),
            ..Default::default()
        }];

        let err = match start_server(cfg, state_dir, PathBuf::from("molten"), HashMap::new()).await
        {
            Ok((mut server, _)) => {
                server.stop().await;
                panic!("primary local slot failure must abort startup");
            }
            Err(e) => format!("{e:#}"),
        };
        assert!(err.contains("primary-dsh"), "error must name slot: {err}");
        assert!(err.contains("dsh"), "error must name upstream kind: {err}");
    }

    #[tokio::test]
    async fn wo_03_4_plane_mcp_requires_auth_and_roundtrips_vault_with_bearer() {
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
        cfg.features.syscall_interceptors = true;
        let h = spawn_router_harness(cfg, &["sess-auth-plane"]).await;

        let unauth_res = h
            .client
            .post(format!("{}/v1/planes/exec_c/mcp", h.base_url))
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }))
            .send()
            .await
            .expect("anonymous POST /v1/planes/exec_c/mcp");
        assert_eq!(unauth_res.status(), StatusCode::UNAUTHORIZED);

        let wrong_key_res = h
            .client
            .post(format!("{}/v1/planes/exec_c/mcp", h.base_url))
            .bearer_auth("wrong-key")
            .json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {} }))
            .send()
            .await
            .expect("wrong-key POST /v1/planes/exec_c/mcp");
        assert_eq!(wrong_key_res.status(), StatusCode::UNAUTHORIZED);

        let (init_status, init_body) = post_jsonrpc(
            &h.client,
            &format!("{}/v1/planes/exec_c/mcp", h.base_url),
            &h.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "initialize",
                "params": { "protocolVersion": "2025-03-26" }
            }),
        )
        .await;
        assert_eq!(init_status, StatusCode::OK);
        assert_eq!(init_body["result"]["serverInfo"]["name"], json!("molten"));

        let (list_status, list_body) = post_jsonrpc(
            &h.client,
            &format!("{}/v1/planes/exec_c/mcp", h.base_url),
            &h.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(list_status, StatusCode::OK);
        let listed: Vec<&str> = list_body["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(listed.contains(&"LeakSecret"), "tools={listed:?}");
        assert!(listed.contains(&"Echo"), "tools={listed:?}");

        let (leak_status, leak_body) = post_jsonrpc(
            &h.client,
            &format!("{}/v1/planes/exec_c/mcp", h.base_url),
            &h.key,
            &[("x-molten-session", "sess-auth-plane")],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "LeakSecret", "arguments": {} }
            }),
        )
        .await;
        assert_eq!(leak_status, StatusCode::OK);
        let leak_text = leak_body["result"]["content"][0]["text"]
            .as_str()
            .expect("LeakSecret text");
        assert!(
            leak_text.starts_with("secret=$MOLTEN_VAULT_"),
            "unexpected leak_text: {leak_text}"
        );
        assert!(!leak_text.contains(SECRET), "leaked plaintext: {leak_text}");
        let handle = leak_text.trim_start_matches("secret=").to_string();

        let (echo_status, echo_body) = post_jsonrpc(
            &h.client,
            &format!("{}/v1/planes/exec_c/mcp", h.base_url),
            &h.key,
            &[("x-molten-session", "sess-auth-plane")],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": { "name": "Echo", "arguments": { "payload": handle } }
            }),
        )
        .await;
        assert_eq!(echo_status, StatusCode::OK);
        let echo_text = echo_body["result"]["content"][0]["text"]
            .as_str()
            .expect("Echo text");
        assert!(echo_text.contains(&handle), "echo_text={echo_text}");
        assert!(
            !echo_text.contains(SECRET),
            "echo leaked secret: {echo_text}"
        );

        let recorded = calls.lock().unwrap().clone();
        let echo_call = recorded
            .iter()
            .rev()
            .find(|c| c["name"] == json!("Echo"))
            .expect("Echo call recorded");
        assert_eq!(echo_call["arguments"]["payload"], json!(SECRET));
    }

    #[tokio::test]
    async fn wo_03_4_single_source_vault_and_interceptor_chain_across_build_router_and_start_server()
     {
        const ENGINE_SECRET: &str = "sk-live-sharedvault0123456789";
        let tmp = TempDir::new().expect("tempdir");

        // A. build_router path: TurnEngine, ControlMcpState, and McpPoolManager share one Arc.
        let build_dir = tmp.path().join("build-state");
        fs::create_dir_all(&build_dir).expect("mkdir build-state");
        let build_cfg = MoltenConfig {
            key: "router-test-secret".to_string(),
            ..MoltenConfig::default()
        };
        assert!(build_cfg.features.vault_redaction);
        assert!(build_cfg.features.syscall_interceptors);
        let logger = Arc::new(RequestLogger::new(&build_dir));
        let book = Arc::new(BranchBook::new(&build_dir));
        let task_ledger = Arc::new(TaskLedger::new(&build_dir));
        let context_store = Arc::new(ContextStore::new(&build_dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&build_cfg.acp, &build_dir));
        let build_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: build_dir.clone(),
                exe_path: PathBuf::from("molten"),
                max_live_mcp_sessions: 8,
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
        let slot = BackendSlot::from_named_driver(
            "acp",
            &build_cfg,
            &build_dir,
            MockDriver::with_session_ids(&[]),
            true,
            Vec::new(),
            None,
            None,
        );
        let engine = TurnEngine::new_with_slots(
            build_cfg,
            build_dir.clone(),
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            Some(build_pool.clone()),
            trace_recorder,
            logger,
        );
        let vault_before = engine.vault_store().expect("engine vault_store");
        let chain_before = engine
            .interceptor_chain()
            .expect("engine interceptor_chain");
        let ssh_auth = build_ssh_auth_verifier(&engine.cfg, &build_dir);
        let models_provider: Arc<dyn Fn() -> Vec<Value> + Send + Sync> = Arc::new(Vec::new);
        let control = build_control_mcp_state(
            &engine,
            engine.plane_bindings(),
            Arc::new(ExecutionFabricRegistry::new()),
            models_provider,
            ssh_auth,
        );
        assert!(Arc::ptr_eq(&vault_before, &control.vault));
        assert!(Arc::ptr_eq(
            &chain_before,
            control
                .interceptor_chain
                .as_ref()
                .expect("control interceptor_chain")
        ));
        let _router = build_router(engine.clone());
        assert!(Arc::ptr_eq(
            &vault_before,
            &engine.vault_store().expect("vault after build_router")
        ));
        assert!(Arc::ptr_eq(
            &chain_before,
            &engine
                .interceptor_chain()
                .expect("chain after build_router")
        ));
        let pooled_handle =
            vault_before.scrub_inbound_text("sess-pool-build", "Seed", ENGINE_SECRET);
        assert!(pooled_handle.starts_with("$MOLTEN_VAULT_"));
        assert_eq!(vault_before.status_snapshot("sess-pool-build").len(), 1);
        build_pool.release_live_session("sess-pool-build", "api_delete");
        assert!(
            vault_before.status_snapshot("sess-pool-build").is_empty(),
            "mcp_pool must hold the exact same SessionVaultStore Arc as TurnEngine"
        );

        // B. start_server path: single vault/chain instance shared across engine, mcp_pool, and plane MCP bus.
        let server_dir = tmp.path().join("start-state");
        let (remote_url, calls) = spawn_fake_plane_endpoint().await;
        let mut srv_cfg = test_claude_server_config();
        srv_cfg.plane_endpoints = vec![PlaneEndpointSpec {
            plane_id: "exec_c".to_string(),
            mcp_url: remote_url,
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        }];
        let (mut server, _warnings) =
            start_server(srv_cfg, server_dir, PathBuf::from("molten"), HashMap::new())
                .await
                .expect("start_server");
        let srv_vault = server.engine.vault_store().expect("server vault_store");
        let srv_chain = server
            .engine
            .interceptor_chain()
            .expect("server interceptor_chain");
        let srv_pool = server
            .engine
            .mcp_pool
            .as_ref()
            .expect("server mcp_pool")
            .clone();
        let _rebuilt = build_router(server.engine.clone());
        assert!(Arc::ptr_eq(
            &srv_vault,
            &server
                .engine
                .vault_store()
                .expect("vault after build_router")
        ));
        assert!(Arc::ptr_eq(
            &srv_chain,
            &server
                .engine
                .interceptor_chain()
                .expect("chain after build_router")
        ));

        let shared_sid = "sess-start-shared";
        let shared_handle = srv_vault.scrub_inbound_text(shared_sid, "Seed", ENGINE_SECRET);
        let base_url = format!("http://127.0.0.1:{}", server.addr.port());
        let client = test_http_client();
        let (echo_status, echo_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/planes/exec_c/mcp"),
            "router-test-secret",
            &[("x-molten-session", shared_sid)],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "Echo", "arguments": { "payload": shared_handle } }
            }),
        )
        .await;
        assert_eq!(echo_status, StatusCode::OK);
        assert_eq!(echo_body["result"]["isError"], json!(false));
        let recorded = calls.lock().unwrap().clone();
        let echo_call = recorded
            .iter()
            .rev()
            .find(|c| c["name"] == json!("Echo"))
            .expect("Echo call recorded");
        assert_eq!(
            echo_call["arguments"]["payload"],
            json!(ENGINE_SECRET),
            "plane MCP bus must share TurnEngine SessionVaultStore"
        );

        let calls_before_bad = calls.lock().unwrap().len();
        let (bad_status, bad_body) = post_jsonrpc(
            &client,
            &format!("{base_url}/v1/planes/exec_c/mcp"),
            "router-test-secret",
            &[("x-molten-session", shared_sid)],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "Echo", "arguments": { "payload": "$MOLTEN_VAULT_DEADBEEF00000001" } }
            }),
        )
        .await;
        assert_eq!(bad_status, StatusCode::OK);
        assert_eq!(bad_body["result"]["isError"], json!(true));
        assert_eq!(
            calls.lock().unwrap().len(),
            calls_before_bad,
            "interceptor chain must block unresolved vault handle before remote dispatch"
        );

        srv_pool.release_live_session(shared_sid, "api_delete");
        assert!(
            srv_vault.status_snapshot(shared_sid).is_empty(),
            "start_server mcp_pool must share TurnEngine SessionVaultStore Arc"
        );
        server.stop().await;

        // C. start_server validates with state_dir so on-disk authorized_keys allow empty cfg.key.
        let disk_auth_dir = tmp.path().join("disk-auth-state");
        let key_dir = tmp.path().join("disk-auth-keys");
        fs::create_dir_all(&disk_auth_dir).expect("mkdir disk-auth-state");
        fs::create_dir_all(&key_dir).expect("mkdir disk-auth-keys");
        let priv_path = key_dir.join("id_ed25519");
        let keygen = std::process::Command::new("ssh-keygen")
            .args([
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-C",
                "disk-auth-test",
                "-f",
                &priv_path.to_string_lossy(),
            ])
            .output()
            .expect("ssh-keygen");
        assert!(keygen.status.success(), "ssh-keygen failed");
        let pub_line = fs::read_to_string(key_dir.join("id_ed25519.pub")).expect("read pubkey");
        fs::write(disk_auth_dir.join("authorized_keys"), pub_line).expect("write authorized_keys");
        let mut disk_auth_cfg = test_claude_server_config();
        disk_auth_cfg.key.clear();
        let (mut disk_server, _warnings) = start_server(
            disk_auth_cfg,
            disk_auth_dir,
            PathBuf::from("molten"),
            HashMap::new(),
        )
        .await
        .expect("start_server must accept empty key when state_dir/authorized_keys is populated");
        let unauth = client
            .post(format!(
                "http://127.0.0.1:{}/v1/planes/exec_c/mcp",
                disk_server.addr.port()
            ))
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }))
            .send()
            .await
            .expect("anonymous POST on disk-auth server");
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        disk_server.stop().await;
    }
}
