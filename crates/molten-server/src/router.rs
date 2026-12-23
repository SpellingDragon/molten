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
use axum::extract::{ConnectInfo, DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use axum::response::Response;
use axum::routing::{get, post};
use futures_util::StreamExt;
use molten_core::config::{MoltenConfig, UpstreamKind};
use molten_core::context_store::ContextStore;
use molten_core::hook_gate::{hook_decision, prepare_mcp_only_workspace};
use molten_core::planes::SessionPlaneBindings;
use molten_core::protocol::{DownstreamProtocol, format_error_body, normalize_inbound_request};
use molten_core::session::BranchBook;
use molten_core::store::{RequestLogger, ensure_dir_0700, home_dir, now_ms};
use molten_core::tasks::TaskLedger;
use molten_core::trace::TraceRecorder;
use molten_core::translate::{base_models, estimate_window_tokens};
use molten_core::vault::SessionVaultStore;
use molten_drivers::ReasoningDriver;
use molten_drivers::acp::{AcpHarnessDriver, write_dsh_patch_file};
use molten_drivers::claude_code::ClaudeCodeHarnessDriver;
use molten_drivers::gemini_api::GeminiApiClient;
use molten_mcp::interceptor::{InterceptorChain, VaultSyscallInterceptor};
use molten_mcp::pool::{McpPoolManager, McpPoolManagerConfig};
use rand::RngCore;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::UnboundedReceiverStream;

use crate::control_mcp::{ControlMcpState, control_mcp_router};
use crate::engine::{ClientAbort, HttpOutcome, TurnEngine, quota_windows};

fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    ab.len() == bb.len() && bool::from(ab.ct_eq(bb))
}

fn is_authorized(headers: &HeaderMap, expected_key: &str) -> bool {
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok())
        && let Some(token) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        && constant_time_eq(token.trim(), expected_key)
    {
        return true;
    }
    if let Some(xkey) = headers.get("x-api-key").and_then(|v| v.to_str().ok())
        && constant_time_eq(xkey.trim(), expected_key)
    {
        return true;
    }
    false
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

async fn handle_models(State(engine): State<Arc<TurnEngine>>, headers: HeaderMap) -> Response {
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
    if !is_authorized(&headers, &engine.cfg.key) {
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::UNAUTHORIZED,
            "invalid_request_error",
            "bad key",
            Vec::new(),
        );
    }
    let t0 = now_ms();
    let refreshed = engine.refresh_models().await;
    let data: Vec<Value> = if !engine.backends.is_empty() {
        let mut seen = HashSet::new();
        let mut items = Vec::new();
        for (backend_id, list) in engine.get_models_by_backend() {
            for m in base_models(&list) {
                if !seen.insert(m.id.clone()) {
                    continue;
                }
                let owner = if m.id.starts_with("claude") {
                    "anthropic"
                } else if backend_id == "dsh" || m.id.starts_with("deepseek") {
                    "deepseek"
                } else {
                    "google"
                };
                items.push(json!({
                    "id": m.id,
                    "object": "model",
                    "owned_by": owner,
                    "created": 0,
                }));
            }
        }
        items
    } else {
        engine
            .get_models()
            .into_iter()
            .map(|m| {
                json!({
                    "id": m.id,
                    "object": "model",
                    "owned_by": "google",
                    "created": 0,
                })
            })
            .collect()
    };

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

async fn handle_quota(State(engine): State<Arc<TurnEngine>>, headers: HeaderMap) -> Response {
    if !is_authorized(&headers, &engine.cfg.key) {
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::UNAUTHORIZED,
            "invalid_request_error",
            "bad key",
            Vec::new(),
        );
    }
    let Some(driver) = &engine.driver else {
        return error_response(
            DownstreamProtocol::OpenAiChat,
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            "no stateful harness subscription behind this server",
            Vec::new(),
        );
    };
    let t0 = now_ms();
    match driver.query_quota().await {
        Ok(raw) => {
            let win = quota_windows(&raw);
            engine.logger.record(json!({
                "rid": "-",
                "how": "quota",
                "status": 200,
                "ms": now_ms() - t0,
            }));
            json_response(StatusCode::OK, Vec::new(), win)
        }
        Err(e) => {
            let why = e.to_string().lines().next().unwrap_or("failed").to_string();
            engine.logger.record(json!({
                "rid": "-",
                "how": "quota",
                "status": 502,
                "ms": now_ms() - t0,
                "err": why,
            }));
            error_response(
                DownstreamProtocol::OpenAiChat,
                StatusCode::BAD_GATEWAY,
                "api_error",
                &format!("quota query failed: {why}"),
                Vec::new(),
            )
        }
    }
}

async fn handle_count_tokens(
    State(engine): State<Arc<TurnEngine>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !is_authorized(&headers, &engine.cfg.key) {
        return error_response(
            DownstreamProtocol::AnthropicMessages,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "bad key",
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
    if !is_authorized(&headers, &engine.cfg.key) {
        return error_response(
            protocol,
            StatusCode::UNAUTHORIZED,
            "invalid_request_error",
            "bad key",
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
    let outcome = engine
        .handle_inference_request(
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
            headers: extra_h,
            body,
        } => json_response(status, extra_h, body),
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
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/event-stream")
                .header("cache-control", "no-cache")
                .header("connection", "keep-alive")
                .body(Body::from_stream(guarded_stream))
                .unwrap()
        }
    }
}

fn build_router_with_control(engine: Arc<TurnEngine>, control: Arc<ControlMcpState>) -> Router {
    let limit = engine.cfg.max_inbound_bytes + 1024;
    let base = Router::new()
        .route("/health", get(handle_health))
        .route("/internal/hook", post(handle_internal_hook))
        .route("/internal/mcp", post(handle_internal_mcp))
        .route("/v1/models", get(handle_models))
        .route("/models", get(handle_models))
        .route("/v1/quota", get(handle_quota))
        .route("/v1/messages/count_tokens", post(handle_count_tokens))
        .route(
            "/v1/chat/completions",
            post(|State(e): State<Arc<TurnEngine>>, m, u, h, b| {
                handle_protocol_turn(e, DownstreamProtocol::OpenAiChat, m, u, h, b)
            }),
        )
        .route(
            "/chat/completions",
            post(|State(e): State<Arc<TurnEngine>>, m, u, h, b| {
                handle_protocol_turn(e, DownstreamProtocol::OpenAiChat, m, u, h, b)
            }),
        )
        .route(
            "/v1/responses",
            post(|State(e): State<Arc<TurnEngine>>, m, u, h, b| {
                handle_protocol_turn(e, DownstreamProtocol::OpenAiResponses, m, u, h, b)
            }),
        )
        .route(
            "/responses",
            post(|State(e): State<Arc<TurnEngine>>, m, u, h, b| {
                handle_protocol_turn(e, DownstreamProtocol::OpenAiResponses, m, u, h, b)
            }),
        )
        .route(
            "/v1/messages",
            post(|State(e): State<Arc<TurnEngine>>, m, u, h, b| {
                handle_protocol_turn(e, DownstreamProtocol::AnthropicMessages, m, u, h, b)
            }),
        )
        .route(
            "/messages",
            post(|State(e): State<Arc<TurnEngine>>, m, u, h, b| {
                handle_protocol_turn(e, DownstreamProtocol::AnthropicMessages, m, u, h, b)
            }),
        )
        .layer(DefaultBodyLimit::max(limit))
        .with_state(engine);
    base.merge(control_mcp_router(control))
}

pub fn build_router(engine: Arc<TurnEngine>) -> Router {
    let bindings = Arc::new(SessionPlaneBindings::new(&engine.dir));
    let vault = engine
        .vault_store()
        .unwrap_or_else(|| Arc::new(SessionVaultStore::new()));
    let control = Arc::new(ControlMcpState::from_config(
        &engine.cfg,
        bindings,
        engine.book.clone(),
        vault,
        engine.clone(),
    ));
    build_router_with_control(engine, control)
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

pub async fn start_server(
    mut cfg: MoltenConfig,
    state_dir: PathBuf,
    exe_path: PathBuf,
    extra_driver_env: HashMap<String, String>,
) -> anyhow::Result<(RunningServer, Vec<String>)> {
    let warnings = cfg.validate().map_err(|e| anyhow::anyhow!(e))?;
    ensure_dir_0700(&state_dir)?;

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
    let plane_bindings = features
        .multi_plane
        .then(|| Arc::new(SessionPlaneBindings::new(&state_dir)));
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
    let has_stateful = upstream_kind.is_stateful_harness() || cfg.has_dsh_secondary();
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

    let mut driver: Option<Arc<dyn ReasoningDriver>> = None;
    let mut secondary_drivers: Vec<Arc<dyn ReasoningDriver>> = Vec::new();
    let mut gemini_api: Option<GeminiApiClient> = None;

    match upstream_kind {
        UpstreamKind::Acp => {
            let cwd = if cfg.acp.mcp_only {
                let ws = prepare_mcp_only_workspace(&state_dir, local_addr.port(), &exe_path)?;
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
                &cfg,
                &cfg.acp,
                cwd,
                extra_driver_env.clone(),
                Some(Arc::new(move || {
                    if let Some(p) = &pool_for_close {
                        p.reset_backend_state("acp");
                    }
                })),
            );
            driver = Some(Arc::new(acp_driver));
        }
        UpstreamKind::Dsh => {
            driver = Some(instantiate_dsh_driver(
                &cfg,
                &state_dir,
                local_addr.port(),
                &exe_path,
                extra_driver_env.clone(),
                &mcp_pool,
            )?);
        }
        UpstreamKind::ClaudeCode => {
            let cwd = cfg
                .claude
                .cwd
                .as_deref()
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    let ws = state_dir.join("workspace");
                    let _ = ensure_dir_0700(&ws);
                    ws
                });
            let claude_driver = ClaudeCodeHarnessDriver::new(
                &cfg,
                &cfg.claude,
                state_dir.clone(),
                cwd,
                extra_driver_env.clone(),
            );
            driver = Some(Arc::new(claude_driver));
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

    if cfg.has_dsh_secondary() {
        secondary_drivers.push(instantiate_dsh_driver(
            &cfg,
            &state_dir,
            local_addr.port(),
            &exe_path,
            extra_driver_env,
            &mcp_pool,
        )?);
    }

    let engine = TurnEngine::new_with_secondary(
        cfg.clone(),
        state_dir,
        driver.clone(),
        secondary_drivers,
        gemini_api,
        book,
        task_ledger,
        context_store,
        mcp_pool.clone(),
        trace_recorder,
        logger,
    );

    if let Some(bindings) = &plane_bindings {
        engine.set_plane_bindings(bindings.clone());
    }
    if let Some(vault) = &vault_store {
        engine.set_vault_store(vault.clone());
    }
    if let Some(chain) = &interceptor_chain {
        engine.set_interceptor_chain(chain.clone());
    }
    let control_state = Arc::new(ControlMcpState::from_config(
        &engine.cfg,
        plane_bindings
            .clone()
            .unwrap_or_else(|| Arc::new(SessionPlaneBindings::new(&engine.dir))),
        engine.book.clone(),
        vault_store
            .clone()
            .unwrap_or_else(|| Arc::new(SessionVaultStore::new())),
        engine.clone(),
    ));

    if has_stateful {
        engine.ensure_driver_ready().await?;
        if cfg.acp.probe_on_start
            && let Some(d) = &driver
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

    let router = build_router_with_control(engine.clone(), control_state);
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
