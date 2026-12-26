use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeZone, Utc};
use http::StatusCode;
use molten_core::anchors::{
    InterruptedToolResultItem, SuspendedCallMeta, classify_read_image_followup, clean_single_line,
    ephemeral_kind, format_interrupted_tool_results_summary, has_image_part,
    pending_conflict_sample, post_suspend_user_messages, tool_text, utf8_truncate,
};
use molten_core::config::{CapabilitySnapshot, MoltenConfig, UpstreamKind};
use molten_core::context_store::ContextStore;
use molten_core::history::{
    BuiltTurn, MediaBudgets, TurnBuildOptions, body_messages, build_turn, chain_of,
    client_session_of, conversation_scope, extract_context_blocks, extract_workspace_dir,
    fingerprints, has_real_user_text, legacy_chain_of, opening_of, runtime_of, split_runtime,
    text_fp,
};
use molten_core::planes::{
    ExecutionPlaneSpec, MOLTEN_ACTIVATE_HEADER, MOLTEN_PLANES_HEADER, MOLTEN_PLANES_JSON_HEADER,
    MOLTEN_WORKSPACE_HEADER, PlaneResolveError, PlaneRouteSource, ResolvedPlaneTarget,
    SessionPlaneBindings, extract_inline_activate_directive, normalize_workspace_path,
    resolve_target_plane, split_model_plane_selector,
};
use molten_core::protocol::{
    DownstreamProtocol, ProtocolStreamEncoder, format_error_body, format_non_stream_reply,
    format_non_stream_tool_calls,
};
use molten_core::session::{
    BranchBook, BranchRecord, MOLTEN_SESSION_HEADER, SessionSelectorError,
    is_valid_attach_session_id,
};
use molten_core::spill::cleanup_spill_files;
use molten_core::store::{
    RequestLogger, cleanup_tmp_files, now_ms, read_json, rotate_file_if_needed, write_json_atomic,
};
use molten_core::tasks::{TaskLedger, parse_task_notification};
use molten_core::trace::{TraceRecorder, compute_chain_divergence};
use molten_core::translate::{
    ModelEntry, ResolvedModel, acp_usage_value, delta_of, estimate_window_tokens,
    resolve_ephemeral_model, resolve_model, strip_effort_suffix, window_usage,
};
use molten_core::vault::SessionVaultStore;
use molten_drivers::gemini_api::{GeminiApiClient, convert_openai_to_gemini, extract_gemini_chunk};
use molten_drivers::{DriverError, PromptOutcome, ReasoningDriver, SessionOpenOptions};
use molten_mcp::interceptor::InterceptorChain;
use molten_mcp::pool::{
    McpPoolManager, ParkedMcpCall, PoolHandle, RuntimeSlot, TurnEnqueueResult, TurnPoolHooks,
};
use molten_mcp::tools::{context_block_tool, control_plane_for, mcp_tools_for};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::control_mcp::{
    LiveSessionRuntimeInfo, SessionActivationOutcome, SessionRuntimeInspector,
};

const RESUMED_NOTICE_BLOCK_MAX_BYTES: usize = 2048;
const RESUMED_NOTICE_SUMMARY_MAX_BYTES: usize = 240;
const MODEL_MISS_REFRESH_COOLDOWN_MS: i64 = 30_000;
const MOLTEN_BACKEND_SLOT_HEADER: &str = "x-molten-backend-slot";
const MOLTEN_EXECUTION_PLANE_HEADER: &str = "x-molten-execution-plane";
pub const MOLTEN_CLIENT_MCP_HEADER: &str = "x-molten-client-mcp";
const FAILOVER_COOLDOWN_MS: i64 = 30_000;

fn header_value<'a>(headers: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .or_else(|| {
            headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value)
        })
        .map(String::as_str)
}

fn client_mcp_header_enabled(headers: &BTreeMap<String, String>) -> bool {
    header_value(headers, MOLTEN_CLIENT_MCP_HEADER).is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes"
        )
    })
}

fn apply_client_mcp_header(
    mut resolved: ResolvedPlaneTarget,
    headers: &BTreeMap<String, String>,
) -> ResolvedPlaneTarget {
    if client_mcp_header_enabled(headers)
        && let Some(spec) = resolved.plane.take()
    {
        resolved.plane = Some(spec.with_client_mcp(true));
    }
    resolved
}

fn strip_inline_activate_message(message: &mut Value) -> Option<String> {
    let content = message.get_mut("content")?;
    match content {
        Value::String(text) => {
            let cleaned = extract_inline_activate_directive(text)?;
            *text = cleaned.clone();
            Some(cleaned)
        }
        Value::Array(parts) => {
            for part in parts.iter_mut() {
                let Some(cleaned) = part
                    .get("text")
                    .and_then(Value::as_str)
                    .and_then(extract_inline_activate_directive)
                else {
                    continue;
                };
                if let Some(obj) = part.as_object_mut() {
                    obj.insert("text".to_string(), Value::String(cleaned.clone()));
                }
                return Some(cleaned);
            }
            None
        }
        _ => None,
    }
}

fn sink_response_headers(sink: &Arc<Mutex<TurnSink>>) -> Vec<(String, String)> {
    sink.lock()
        .map(|s| s.response_headers())
        .unwrap_or_default()
}

fn merge_response_headers(
    mut base: Vec<(String, String)>,
    extra: Vec<(String, String)>,
) -> Vec<(String, String)> {
    for (name, value) in extra {
        if let Some(entry) = base
            .iter_mut()
            .find(|(key, _)| key.eq_ignore_ascii_case(&name))
        {
            *entry = (name, value);
        } else {
            base.push((name, value));
        }
    }
    base
}

fn finish_sink_outcome(
    outcome: HttpOutcome,
    sink_headers: Vec<(String, String)>,
) -> (HttpOutcome, Vec<(String, String)>) {
    let merged = match &outcome {
        HttpOutcome::Json { headers, .. } => merge_response_headers(headers.clone(), sink_headers),
        HttpOutcome::Sse { .. } => sink_headers,
    };
    (outcome, merged)
}

fn set_sink_session_headers(
    sink: &Arc<Mutex<TurnSink>>,
    session_id: &str,
    backend_id: &str,
    execution_plane: Option<&str>,
) {
    if let Ok(mut s) = sink.lock() {
        if !session_id.is_empty() {
            s.upsert_response_header(MOLTEN_SESSION_HEADER, session_id);
        }
        if !backend_id.is_empty() {
            s.upsert_response_header(MOLTEN_BACKEND_SLOT_HEADER, backend_id);
        }
        if let Some(plane_id) = execution_plane.filter(|p| !p.is_empty()) {
            s.upsert_response_header(MOLTEN_EXECUTION_PLANE_HEADER, plane_id);
        }
    }
}

fn extract_workspace_from_messages(messages: &[Value]) -> Option<String> {
    for msg in messages.iter().rev() {
        let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
        let raw = tool_text(msg.get("content").unwrap_or(&Value::Null));
        if raw.is_empty() {
            continue;
        }
        if matches!(role, "system" | "developer")
            && let Some(dir) = extract_workspace_dir(&raw)
            && let Some(norm) = normalize_workspace_path(&dir)
        {
            return Some(norm);
        }
        if role == "user"
            && let Some(start) = raw.find("<cwd>")
            && let Some(end_rel) = raw[start + 5..].find("</cwd>")
            && let Some(norm) = normalize_workspace_path(&raw[start + 5..start + 5 + end_rel])
        {
            return Some(norm);
        }
    }
    None
}

fn extract_request_workspace(
    headers: &BTreeMap<String, String>,
    runtime_env: &str,
    messages: &[Value],
    fallback_workspace: Option<String>,
) -> Option<String> {
    header_value(headers, MOLTEN_WORKSPACE_HEADER)
        .and_then(normalize_workspace_path)
        .or_else(|| {
            extract_workspace_dir(runtime_env).and_then(|dir| normalize_workspace_path(&dir))
        })
        .or_else(|| extract_workspace_from_messages(messages))
        .or_else(|| fallback_workspace.and_then(|ws| normalize_workspace_path(&ws)))
}

fn resolve_model_for_slot(
    slot: &BackendSlot,
    candidate: &str,
    explicit_effort: Option<&str>,
) -> Option<ResolvedModel> {
    let tail = candidate.rsplit('/').next().unwrap_or(candidate);
    let (_, suffix) = strip_effort_suffix(tail);
    let eff = explicit_effort
        .or(suffix)
        .or(Some(slot.default_effort.as_str()));
    let mut m = resolve_model(&slot.get_models(), candidate, eff)?;
    if slot.driver.kind() == UpstreamKind::Dsh
        && !m.effort.is_empty()
        && strip_effort_suffix(&m.id).1.is_none()
    {
        m.id = format!("{}-{}", m.base, m.effort);
    }
    Some(m)
}

fn fallback_model_for_slot(slot: &BackendSlot) -> Option<ResolvedModel> {
    let models = slot.get_models();
    let first = models.first()?;
    let (base, _) = strip_effort_suffix(&first.id);
    let raw_effort = slot.default_effort.trim();
    let effort = if raw_effort.is_empty() {
        "high".to_string()
    } else {
        raw_effort.to_string()
    };
    let mut m = ResolvedModel {
        id: first.id.clone(),
        base: base.to_string(),
        effort,
    };
    if slot.driver.kind() == UpstreamKind::Dsh
        && !m.effort.is_empty()
        && strip_effort_suffix(&m.id).1.is_none()
    {
        m.id = format!("{}-{}", m.base, m.effort);
    }
    Some(m)
}

fn suspended_turn_can_resume(act: &ActiveTurn, messages: &[Value]) -> bool {
    let Ok(inner) = act.inner.lock() else {
        return false;
    };
    let Some(susp) = &inner.suspended else {
        return false;
    };
    let ids: HashSet<&str> = susp.calls.iter().map(|c| c.openai_id.as_str()).collect();
    messages.iter().any(|msg| {
        msg.get("role").and_then(Value::as_str) == Some("tool")
            && msg
                .get("tool_call_id")
                .and_then(Value::as_str)
                .is_some_and(|id| ids.contains(id))
    })
}

fn synthesize_full_body_from_transcript(
    body: &Value,
    prior_transcript: &[Value],
    zero_prefix_attach: bool,
) -> Value {
    if prior_transcript.is_empty() {
        return body.clone();
    }
    let Some(obj) = body.as_object() else {
        return body.clone();
    };
    let messages = obj
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let dialogue = body_messages(&messages);
    let delta: Vec<Value> = if zero_prefix_attach {
        dialogue
    } else if prior_transcript.len() > dialogue.len() {
        let prior_fps = fingerprints(prior_transcript);
        let dialogue_fps = fingerprints(&dialogue);
        let shared = prior_fps
            .iter()
            .zip(dialogue_fps.iter())
            .take_while(|(a, b)| a == b)
            .count();
        if shared >= dialogue.len() {
            return body.clone();
        }
        dialogue[shared..].to_vec()
    } else {
        return body.clone();
    };
    if delta.is_empty() {
        return body.clone();
    }
    let mut combined: Vec<Value> = messages
        .iter()
        .filter(|m| {
            let role = m.get("role").and_then(Value::as_str).unwrap_or("");
            role == "system" || role == "developer"
        })
        .cloned()
        .collect();
    combined.extend(prior_transcript.iter().cloned());
    combined.extend(delta);
    let mut next_obj = obj.clone();
    next_obj.insert("messages".to_string(), Value::Array(combined));
    Value::Object(next_obj)
}

fn plane_error_parts(err: &PlaneResolveError) -> (StatusCode, &'static str) {
    match err {
        PlaneResolveError::ForbiddenPlane(_) => (StatusCode::FORBIDDEN, "permission_error"),
        _ => (StatusCode::BAD_REQUEST, "invalid_request_error"),
    }
}

fn opening_summary_of(messages: &[Value]) -> String {
    let Some(first_user) = messages
        .iter()
        .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
    else {
        return String::new();
    };
    let raw = tool_text(first_user.get("content").unwrap_or(&Value::Null));
    let line = raw
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("");
    let collapsed = line.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(160).collect()
}

pub enum HttpOutcome {
    Json {
        status: StatusCode,
        headers: Vec<(String, String)>,
        body: Value,
    },
    Sse {
        rx: mpsc::UnboundedReceiver<String>,
    },
}

const SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const SSE_FIRST_PAYLOAD_KEEPALIVE_DELAY: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeepaliveTick {
    Continue,
    Stopped,
    Disconnected,
}

#[derive(Clone)]
enum KeepaliveAbort {
    Client(Arc<ClientAbort>),
    Flag(Arc<AtomicBool>),
}

impl KeepaliveAbort {
    fn is_aborted(&self) -> bool {
        match self {
            Self::Client(c) => c.is_aborted(),
            Self::Flag(f) => f.load(Ordering::Acquire),
        }
    }

    fn signal_aborted(&self) {
        match self {
            Self::Client(c) => c.abort(),
            Self::Flag(f) => f.store(true, Ordering::Release),
        }
    }
}

pub struct TurnSink {
    pub protocol: DownstreamProtocol,
    pub stream: bool,
    pub rid: String,
    pub created: i64,
    pub shown_model: String,
    pub response_headers: Vec<(String, String)>,
    encoder: ProtocolStreamEncoder,
    head_tx: Option<oneshot::Sender<HttpOutcome>>,
    sse_tx: Option<mpsc::UnboundedSender<String>>,
    started_at: tokio::time::Instant,
    last_emit: tokio::time::Instant,
    has_semantic_payload: bool,
    finished: bool,
}

impl TurnSink {
    pub fn new(
        protocol: DownstreamProtocol,
        stream: bool,
        rid: String,
        created: i64,
        shown_model: String,
    ) -> (Arc<Mutex<Self>>, oneshot::Receiver<HttpOutcome>) {
        let (head_tx, head_rx) = oneshot::channel();
        let encoder = ProtocolStreamEncoder::new(protocol, &rid, created, &shown_model);
        let now = tokio::time::Instant::now();
        let sink = Arc::new(Mutex::new(Self {
            protocol,
            stream,
            rid,
            created,
            shown_model,
            response_headers: Vec::new(),
            encoder,
            head_tx: Some(head_tx),
            sse_tx: None,
            started_at: now,
            last_emit: now,
            has_semantic_payload: false,
            finished: false,
        }));
        (sink, head_rx)
    }

    pub fn upsert_response_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        let value = value.into();
        if let Some(entry) = self
            .response_headers
            .iter_mut()
            .find(|(key, _)| key.eq_ignore_ascii_case(&name))
        {
            *entry = (name, value);
        } else {
            self.response_headers.push((name, value));
        }
    }

    pub fn response_headers(&self) -> Vec<(String, String)> {
        self.response_headers.clone()
    }

    fn ensure_sse(&mut self) -> Option<&mpsc::UnboundedSender<String>> {
        if self.sse_tx.is_none()
            && let Some(tx) = self.head_tx.take()
        {
            let (sse_tx, sse_rx) = mpsc::unbounded_channel();
            if tx.send(HttpOutcome::Sse { rx: sse_rx }).is_ok() {
                self.sse_tx = Some(sse_tx);
            }
        }
        self.sse_tx.as_ref()
    }

    pub fn mark_keepalive_started(&mut self) {
        let now = tokio::time::Instant::now();
        self.started_at = now;
        if !self.has_semantic_payload && self.sse_tx.is_none() {
            self.last_emit = now;
        }
    }

    pub fn mark_aborted(&mut self) {
        self.finished = true;
        self.head_tx = None;
        self.sse_tx = None;
    }

    pub fn send_preempted_conflict(&mut self) {
        self.finish_error(
            StatusCode::CONFLICT,
            "session_preempted",
            "session taken over by another active control endpoint",
            Vec::new(),
        );
    }

    fn next_keepalive_wait(
        &self,
        interval: Duration,
        first_payload_delay: Duration,
    ) -> Option<Duration> {
        if self.finished || !self.stream {
            return None;
        }
        if self.sse_tx.as_ref().is_some_and(|tx| tx.is_closed()) {
            return None;
        }
        let now = tokio::time::Instant::now();
        let mut next_at = self.last_emit + interval;
        if !self.has_semantic_payload {
            let semantic_at = self.started_at + first_payload_delay;
            if semantic_at < next_at {
                next_at = semantic_at;
            }
        }
        Some(next_at.saturating_duration_since(now))
    }

    pub fn send_keepalive_if_idle(
        &mut self,
        interval: Duration,
        first_payload_delay: Duration,
    ) -> KeepaliveTick {
        if self.finished || !self.stream {
            return KeepaliveTick::Stopped;
        }
        if self.sse_tx.as_ref().is_some_and(|tx| tx.is_closed()) {
            return KeepaliveTick::Disconnected;
        }
        let now = tokio::time::Instant::now();
        let need_first_payload = !self.has_semantic_payload
            && now.saturating_duration_since(self.started_at) >= first_payload_delay;
        let need_transport = now.saturating_duration_since(self.last_emit) >= interval;
        if !need_first_payload && !need_transport {
            return KeepaliveTick::Continue;
        }
        let frame = if need_first_payload {
            self.encoder.encode_first_payload_keepalive()
        } else {
            self.encoder.encode_keepalive()
        };
        if frame.is_empty() {
            return KeepaliveTick::Continue;
        }
        let Some(tx) = self.ensure_sse() else {
            return KeepaliveTick::Disconnected;
        };
        if tx.send(frame).is_err() {
            return KeepaliveTick::Disconnected;
        }
        if need_first_payload {
            self.has_semantic_payload = true;
        }
        self.last_emit = now;
        KeepaliveTick::Continue
    }

    pub fn send_reasoning(&mut self, reasoning: &str) {
        if self.finished || !self.stream || reasoning.is_empty() {
            return;
        }
        let frame = self.encoder.encode_reasoning(reasoning);
        if !frame.is_empty()
            && let Some(tx) = self.ensure_sse()
        {
            let _ = tx.send(frame);
            self.has_semantic_payload = true;
            self.last_emit = tokio::time::Instant::now();
        }
    }

    pub fn send_text(&mut self, text: &str) {
        if self.finished || !self.stream || text.is_empty() {
            return;
        }
        let frame = self.encoder.encode_text(text);
        if !frame.is_empty()
            && let Some(tx) = self.ensure_sse()
        {
            let _ = tx.send(frame);
            self.has_semantic_payload = true;
            self.last_emit = tokio::time::Instant::now();
        }
    }

    pub fn finish_reply(
        &mut self,
        full_text: &str,
        unstreamed_tail: &str,
        reasoning: Option<&str>,
        usage: &Value,
    ) {
        if self.finished {
            return;
        }
        self.finished = true;
        if self.stream {
            if !unstreamed_tail.is_empty() {
                let tail_frame = self.encoder.encode_text(unstreamed_tail);
                if !tail_frame.is_empty()
                    && let Some(tx) = self.ensure_sse()
                {
                    let _ = tx.send(tail_frame);
                }
            }
            let fin = self.encoder.encode_finish_stop(usage);
            if let Some(tx) = self.ensure_sse() {
                let _ = tx.send(fin);
            }
            self.sse_tx = None;
        } else if let Some(tx) = self.head_tx.take() {
            let body = format_non_stream_reply(
                self.protocol,
                &self.rid,
                self.created,
                &self.shown_model,
                full_text,
                reasoning,
                usage,
            );
            let _ = tx.send(HttpOutcome::Json {
                status: StatusCode::OK,
                headers: self.response_headers.clone(),
                body,
            });
        }
    }

    pub fn finish_tool_calls(&mut self, payload: &[Value], reasoning: Option<&str>, usage: &Value) {
        if self.finished {
            return;
        }
        self.finished = true;
        if self.stream {
            let frame = self.encoder.encode_tool_calls(payload, usage);
            if let Some(tx) = self.ensure_sse() {
                let _ = tx.send(frame);
            }
            self.sse_tx = None;
        } else if let Some(tx) = self.head_tx.take() {
            let body = format_non_stream_tool_calls(
                self.protocol,
                &self.rid,
                self.created,
                &self.shown_model,
                payload,
                reasoning,
                usage,
            );
            let _ = tx.send(HttpOutcome::Json {
                status: StatusCode::OK,
                headers: self.response_headers.clone(),
                body,
            });
        }
    }

    pub fn finish_error(
        &mut self,
        status: StatusCode,
        code: &str,
        message: &str,
        headers: Vec<(String, String)>,
    ) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Some(tx) = self.head_tx.take() {
            let body = format_error_body(self.protocol, status.as_u16(), code, message);
            let _ = tx.send(HttpOutcome::Json {
                status,
                headers,
                body,
            });
        } else if let Some(sse) = self.sse_tx.take() {
            let frame = self
                .encoder
                .encode_sse_error(status.as_u16(), code, message);
            let _ = sse.send(frame);
        }
    }
}

fn spawn_sse_keepalive(
    sink: &Arc<Mutex<TurnSink>>,
    interval: Duration,
    first_payload_delay: Duration,
    abort_hook: Option<KeepaliveAbort>,
) {
    let is_stream = sink.lock().ok().is_some_and(|mut s| {
        if !s.stream || s.finished {
            return false;
        }
        s.mark_keepalive_started();
        true
    });
    if !is_stream {
        return;
    }
    let weak = Arc::downgrade(sink);
    tokio::spawn(async move {
        loop {
            if abort_hook.as_ref().is_some_and(KeepaliveAbort::is_aborted) {
                break;
            }
            let wait = {
                let Some(strong) = weak.upgrade() else {
                    break;
                };
                let Ok(s) = strong.lock() else {
                    break;
                };
                s.next_keepalive_wait(interval, first_payload_delay)
            };
            let Some(delay) = wait else {
                break;
            };
            if !delay.is_zero() {
                match &abort_hook {
                    Some(KeepaliveAbort::Client(ca)) => {
                        let notified = ca.notify.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if ca.is_aborted() {
                            break;
                        }
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = notified => break,
                        }
                    }
                    _ => {
                        tokio::time::sleep(delay).await;
                    }
                }
            }
            if abort_hook.as_ref().is_some_and(KeepaliveAbort::is_aborted) {
                break;
            }
            let tick = {
                let Some(strong) = weak.upgrade() else {
                    break;
                };
                let Ok(mut s) = strong.lock() else {
                    break;
                };
                s.send_keepalive_if_idle(interval, first_payload_delay)
            };
            match tick {
                KeepaliveTick::Continue => {}
                KeepaliveTick::Stopped => break,
                KeepaliveTick::Disconnected => {
                    if let Some(hook) = &abort_hook {
                        hook.signal_aborted();
                    }
                    break;
                }
            }
        }
    });
}

#[derive(Debug, Clone)]
struct ResumedNotice {
    block_id: String,
    pointer: String,
    task_id: Option<String>,
    agent_id: Option<String>,
    status: Option<String>,
    summary: String,
}

fn extract_resumed_notices(
    messages: &[Value],
    from_turn_items: usize,
    delivered_ids: &HashSet<String>,
) -> Vec<ResumedNotice> {
    static PTR_RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let ptr_re = PTR_RE.get_or_init(|| {
        regex::Regex::new(r"(?i)\[task-notification block=(tn-[a-z0-9_-]+)\]").unwrap()
    });
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for m in post_suspend_user_messages(messages, from_turn_items) {
        let raw = tool_text(m.get("content").unwrap_or(&Value::Null));
        let split = split_runtime(&raw);
        for blk in &split.blocks {
            if blk.kind != "task-notice" || blk.block_id.is_empty() {
                continue;
            }
            if delivered_ids.contains(&blk.block_id) || !seen.insert(blk.block_id.clone()) {
                continue;
            }
            let parsed = parse_task_notification(&blk.raw);
            let sum = parsed
                .as_ref()
                .map(|p| clean_single_line(&p.summary))
                .unwrap_or_default();
            out.push(ResumedNotice {
                pointer: format!("[task-notification block={}]", blk.block_id),
                block_id: blk.block_id.clone(),
                task_id: parsed
                    .as_ref()
                    .map(|p| clean_single_line(&p.task_id))
                    .filter(|s| !s.is_empty()),
                agent_id: parsed
                    .as_ref()
                    .and_then(|p| p.agent_id.as_deref())
                    .map(clean_single_line)
                    .filter(|s| !s.is_empty()),
                status: parsed
                    .as_ref()
                    .map(|p| clean_single_line(&p.status))
                    .filter(|s| !s.is_empty()),
                summary: if sum.is_empty() {
                    String::new()
                } else {
                    utf8_truncate(&sum, RESUMED_NOTICE_SUMMARY_MAX_BYTES, "…")
                },
            });
        }
        for caps in ptr_re.captures_iter(&split.body) {
            let bid = caps[1].to_string();
            if delivered_ids.contains(&bid) || !seen.insert(bid.clone()) {
                continue;
            }
            out.push(ResumedNotice {
                pointer: format!("[task-notification block={bid}]"),
                block_id: bid,
                task_id: None,
                agent_id: None,
                status: None,
                summary: String::new(),
            });
        }
    }
    out
}

fn format_resumed_notice_block(notices: &[ResumedNotice]) -> Option<Value> {
    if notices.is_empty() {
        return None;
    }
    let header = "[SYSTEM NOTIFICATION - BACKGROUND TASK EVENT]\nAutomated background-task completion/update event arrived while the tool ran (NOT user input):";
    let footer = "Use local_mcp.task_result or local_mcp.get_context_block for full output. Do NOT wait for this background task to wake this turn again.";

    let fmt_line = |n: &ResumedNotice, sum_cap: usize, inc_agent: bool| -> String {
        let mut parts = Vec::new();
        if let Some(tid) = &n.task_id {
            parts.push(format!("task_id={tid}"));
        }
        if inc_agent && let Some(aid) = &n.agent_id {
            parts.push(format!("agent_id={aid}"));
        }
        if let Some(st) = &n.status {
            parts.push(format!("status={st}"));
        }
        parts.push(n.pointer.clone());
        if sum_cap > 0 && !n.summary.is_empty() {
            let s = utf8_truncate(&n.summary, sum_cap, "…");
            if !s.is_empty() {
                parts.push(format!("summary={s}"));
            }
        }
        format!("- {}", parts.join(" "))
    };

    let render = |lines: &[String]| format!("{header}\n{}\n{footer}", lines.join("\n"));

    let full_lines: Vec<String> = notices
        .iter()
        .map(|n| fmt_line(n, RESUMED_NOTICE_SUMMARY_MAX_BYTES, true))
        .collect();
    let full = render(&full_lines);
    if full.len() <= RESUMED_NOTICE_BLOCK_MAX_BYTES {
        return Some(json!({ "type": "text", "text": full }));
    }

    let bare_lines: Vec<String> = notices.iter().map(|n| fmt_line(n, 0, false)).collect();
    let bare = render(&bare_lines);
    if bare.len() <= RESUMED_NOTICE_BLOCK_MAX_BYTES {
        return Some(json!({ "type": "text", "text": bare }));
    }

    let trunc = utf8_truncate(
        &render(&[notices[0].pointer.clone()]),
        RESUMED_NOTICE_BLOCK_MAX_BYTES,
        "…",
    );
    Some(json!({ "type": "text", "text": trunc }))
}

pub fn quota_windows(usage: &Value) -> Value {
    let mut out = Map::new();
    let groups = usage
        .get("command")
        .and_then(|c| c.get("data"))
        .and_then(|d| d.get("groups"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    for g in groups {
        let name = g.get("name").and_then(Value::as_str).unwrap_or("");
        let lower = name.to_ascii_lowercase();
        let family = if lower.contains("gemini") {
            "gemini".to_string()
        } else if lower.contains("claude") {
            "claude".to_string()
        } else {
            let cleaned: String = lower
                .chars()
                .filter(|c| c.is_ascii_alphanumeric())
                .collect();
            if cleaned.is_empty() {
                "group".to_string()
            } else {
                cleaned
            }
        };
        if let Some(buckets) = g.get("buckets").and_then(Value::as_array) {
            for b in buckets {
                let win = b.get("window").and_then(Value::as_str).unwrap_or("");
                let suffix = if win == "5h" {
                    "5h".to_string()
                } else {
                    let mut chars = win.chars();
                    match chars.next() {
                        Some(first) => format!("{}{}", first.to_ascii_uppercase(), chars.as_str()),
                        None => String::new(),
                    }
                };
                let key = format!("{family}{suffix}");
                let rem = b
                    .get("remaining_fraction")
                    .and_then(Value::as_f64)
                    .unwrap_or(1.0);
                let used = ((1.0 - rem) * 10_000.0).round() / 10_000.0;
                let mut entry = Map::new();
                entry.insert("used".into(), json!(used));
                if let Some(rt) = b.get("reset_time").and_then(Value::as_str) {
                    entry.insert("reset".into(), json!(rt));
                }
                out.insert(key, Value::Object(entry));
            }
        }
    }
    append_codex_quota_windows(usage, &mut out);
    Value::Object(out)
}

fn append_codex_quota_windows(usage: &Value, out: &mut Map<String, Value>) {
    let mut buckets: Vec<(String, &Map<String, Value>)> = Vec::new();
    if let Some(by_id) = usage.get("rateLimitsByLimitId").and_then(Value::as_object)
        && !by_id.is_empty()
    {
        for (k, v) in by_id {
            if let Some(obj) = v.as_object() {
                buckets.push((k.clone(), obj));
            }
        }
    } else if let Some(single) = usage.get("rateLimits").and_then(Value::as_object) {
        let limit_id = single
            .get("limitId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("codex")
            .to_string();
        buckets.push((limit_id, single));
    }
    for (limit_key, bucket) in buckets {
        let raw_id = bucket
            .get("limitId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(limit_key.as_str());
        let cleaned: String = raw_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric())
            .collect::<String>()
            .to_ascii_lowercase();
        let family = if cleaned.is_empty() || cleaned == "codex" {
            "codex"
        } else {
            cleaned.as_str()
        };
        for slot_name in ["primary", "secondary"] {
            let Some(w) = bucket.get(slot_name).and_then(Value::as_object) else {
                continue;
            };
            let Some(used_pct) = w.get("usedPercent").and_then(Value::as_f64) else {
                continue;
            };
            if !used_pct.is_finite() {
                continue;
            }
            let suffix = match w
                .get("windowDurationMins")
                .and_then(Value::as_f64)
                .filter(|m| m.is_finite() && *m > 0.0)
            {
                Some(m) => {
                    let mins = m.round() as u64;
                    if mins == 10_080 {
                        "Weekly".to_string()
                    } else if mins == 1_440 {
                        "Daily".to_string()
                    } else if mins % 1_440 == 0 {
                        format!("{}d", mins / 1_440)
                    } else if mins % 60 == 0 {
                        format!("{}h", mins / 60)
                    } else {
                        format!("{mins}m")
                    }
                }
                None if slot_name == "primary" => "Primary".to_string(),
                None => "Secondary".to_string(),
            };
            let used = ((used_pct / 100.0).clamp(0.0, 1.0) * 10_000.0).round() / 10_000.0;
            let mut entry = Map::new();
            entry.insert("used".into(), json!(used));
            if let Some(rt) = w.get("resetsAt")
                && (rt.is_number() || rt.as_str().is_some_and(|s| !s.trim().is_empty()))
            {
                entry.insert("reset".into(), rt.clone());
            }
            out.insert(format!("{family}{suffix}"), Value::Object(entry));
        }
    }
}

#[derive(Debug, Clone)]
struct CheckpointState {
    items: usize,
    turn_items: usize,
    chain: String,
}

#[derive(Debug)]
struct SuspendedState {
    calls: Vec<Arc<ParkedMcpCall>>,
    payload: Vec<Value>,
    usage: Value,
    request_turn_items: usize,
    request_chain: String,
    round: usize,
}

struct InterruptState {
    messages: Vec<Value>,
    system_messages: Vec<Value>,
    control_plane: String,
    control_plane_fp: String,
    cp_hash: Option<String>,
    runtime_hint: bool,
    context_block_available: bool,
    rid: String,
    model_id: String,
    calls_total: usize,
    completed: usize,
    cancelled: bool,
    timer: Option<JoinHandle<()>>,
    tool_results: Vec<InterruptedToolResultItem>,
}

struct ActiveTurnInner {
    session_id: String,
    branch_session_id: Option<String>,
    backend_id: String,
    scope: String,
    opening: String,
    opening_summary: String,
    client_session_fp: String,
    model: String,
    instructions_fp: String,
    control_plane_fp: String,
    gate_key: String,
    gate_token: u64,
    t0: i64,
    sink: Option<Arc<Mutex<TurnSink>>>,
    aborted: bool,
    shutting_down: bool,
    superseded: bool,
    mcp_orphaned: bool,
    activation_preempted: bool,
    finished: bool,
    sent: bool,
    pending: Vec<Arc<ParkedMcpCall>>,
    tool_suspended: bool,
    window_timer: Option<JoinHandle<()>>,
    window_deadline_ms: i64,
    suspended: Option<SuspendedState>,
    interrupt: Option<InterruptState>,
    checkpoint: Option<CheckpointState>,
    deferred_notices: Vec<String>,
    delivered_notice_ids: HashSet<String>,
    rounds: usize,
    latest_body: Value,
    latest_count: usize,
    latest_turn_items: usize,
    latest_chain_tail: String,
    window_tokens: u64,
    thought: String,
    base_log: Map<String, Value>,
}

#[derive(Default)]
pub struct ClientAbort {
    pub flag: Arc<AtomicBool>,
    pub notify: Notify,
}

impl ClientAbort {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn is_aborted(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    pub fn abort(&self) {
        if !self.flag.swap(true, Ordering::AcqRel) {
            self.notify.notify_waiters();
        }
    }
}

struct ActiveTurn {
    inner: Mutex<ActiveTurnInner>,
    aborted_flag: AtomicBool,
    done_notify: Notify,
    leg_done_notify: Notify,
}

#[derive(Clone)]
struct GateEntry {
    token: u64,
    aborted: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CooldownFile {
    until: i64,
    reason: String,
    at: i64,
}

struct FailoverSwitchedContext {
    slot: Arc<BackendSlot>,
    model: ResolvedModel,
    session_id: String,
    turn: BuiltTurn,
    control_plane: molten_mcp::tools::ControlPlaneSnapshot,
}

enum FailoverSwitchOutcome {
    Switched(Box<FailoverSwitchedContext>),
    Exhausted,
    Fatal(DriverError),
}

pub struct BackendSlot {
    pub id: String,
    pub is_primary: bool,
    pub driver: Arc<dyn ReasoningDriver>,
    pub default_effort: String,
    pub mcp_only: bool,
    pub mcp_ready_wait_ms: u64,
    pub mcp_ready_retries: usize,
    pub fallback_slots: Vec<String>,
    pub custom_default_planes: Option<Vec<String>>,
    pub custom_allowed_planes: Option<Vec<String>>,
    models: Mutex<Vec<ModelEntry>>,
    consecutive_failures: AtomicU64,
    cooldown: Mutex<(i64, String)>,
}

impl BackendSlot {
    fn from_driver(
        cfg: &MoltenConfig,
        dir: &std::path::Path,
        driver: Arc<dyn ReasoningDriver>,
        is_primary: bool,
    ) -> Arc<Self> {
        let id = driver.display_name().to_string();
        Self::from_named_driver(id, cfg, dir, driver, is_primary, Vec::new(), None, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_named_driver(
        id: impl Into<String>,
        cfg: &MoltenConfig,
        dir: &std::path::Path,
        driver: Arc<dyn ReasoningDriver>,
        is_primary: bool,
        fallback_slots: Vec<String>,
        custom_default_planes: Option<Vec<String>>,
        custom_allowed_planes: Option<Vec<String>>,
    ) -> Arc<Self> {
        let id = id.into();
        let cd_path = if is_primary {
            dir.join("cooldown.json")
        } else {
            dir.join(format!("cooldown-{id}.json"))
        };
        let saved_cd = read_json::<CooldownFile>(&cd_path)
            .filter(|c| c.until > now_ms())
            .map(|c| (c.until, c.reason))
            .unwrap_or_else(|| (0, String::new()));

        let (default_effort, mcp_only, mcp_ready_wait_ms, mcp_ready_retries) = match driver.kind() {
            UpstreamKind::Dsh => (
                cfg.dsh.effort.clone(),
                cfg.dsh.mcp_only,
                cfg.dsh.effective_mcp_ready_wait_ms(),
                cfg.dsh.mcp_ready_retries,
            ),
            UpstreamKind::ClaudeCode => {
                let stream_cfg = cfg.effective_stream_cli_config(&cfg.upstream);
                (stream_cfg.effort.clone(), stream_cfg.strict_mcp, 0, 0)
            }
            UpstreamKind::Codex => (cfg.codex.effort.clone(), cfg.codex.strict_mcp, 0, 0),
            UpstreamKind::Acp | UpstreamKind::GeminiApi => (
                cfg.acp.effort.clone(),
                cfg.acp.mcp_only,
                cfg.acp.effective_mcp_ready_wait_ms(),
                cfg.acp.mcp_ready_retries,
            ),
        };

        Arc::new(Self {
            id,
            is_primary,
            driver,
            default_effort,
            mcp_only,
            mcp_ready_wait_ms,
            mcp_ready_retries,
            fallback_slots,
            custom_default_planes,
            custom_allowed_planes,
            models: Mutex::new(Vec::new()),
            consecutive_failures: AtomicU64::new(0),
            cooldown: Mutex::new(saved_cd),
        })
    }

    pub fn get_models(&self) -> Vec<ModelEntry> {
        self.models.lock().map(|g| g.clone()).unwrap_or_default()
    }

    pub fn set_models(&self, list: Vec<ModelEntry>) {
        if let Ok(mut g) = self.models.lock() {
            *g = list;
        }
    }

    pub fn is_cooling_down(&self) -> Option<(i64, String)> {
        let g = self.cooldown.lock().ok()?;
        let now = now_ms();
        (g.0 > now).then(|| (g.0 - now, g.1.clone()))
    }

    pub fn cool_down(&self, dir: &std::path::Path, ms: i64, reason: &str) {
        let until = now_ms() + ms;
        if let Ok(mut g) = self.cooldown.lock()
            && until > g.0
        {
            *g = (until, reason.to_string());
        }
        let cd_path = if self.is_primary {
            dir.join("cooldown.json")
        } else {
            dir.join(format!("cooldown-{}.json", self.id))
        };
        let _ = write_json_atomic(
            &cd_path,
            &CooldownFile {
                until,
                reason: reason.to_string(),
                at: now_ms(),
            },
        );
    }

    pub fn record_success(&self) {
        self.consecutive_failures.store(0, Ordering::Relaxed);
    }

    pub fn record_failure(&self, dir: &std::path::Path) {
        let prev = self.consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1;
        if prev >= 3 {
            self.cool_down(dir, 60_000, "upstream_errors");
            self.consecutive_failures.store(0, Ordering::Relaxed);
        }
    }
}

pub struct TurnEngine {
    pub cfg: MoltenConfig,
    pub dir: PathBuf,
    pub driver: Option<Arc<dyn ReasoningDriver>>,
    pub backends: Vec<Arc<BackendSlot>>,
    pub gemini_api: Option<GeminiApiClient>,
    pub book: Arc<BranchBook>,
    pub task_ledger: Arc<TaskLedger>,
    pub context_store: Arc<ContextStore>,
    pub mcp_pool: Option<Arc<McpPoolManager>>,
    pub trace_recorder: Arc<TraceRecorder>,
    pub logger: Arc<RequestLogger>,
    plane_bindings: Mutex<Option<Arc<SessionPlaneBindings>>>,
    vault_store: Mutex<Option<Arc<SessionVaultStore>>>,
    interceptor_chain: Mutex<Option<Arc<InterceptorChain>>>,
    ssh_auth: Mutex<Option<Arc<molten_core::ssh_auth::SshAuthVerifier>>>,
    opening_summaries: Mutex<HashMap<String, String>>,
    shutting_down: AtomicBool,
    next_gate_token: AtomicU64,
    next_start_ms: Mutex<i64>,
    consecutive_failures: AtomicU64,
    cooldown: Mutex<(i64, String)>,
    models: Mutex<Vec<ModelEntry>>,
    last_miss_refresh_ms: AtomicU64,
    opening_gates: Mutex<HashMap<String, GateEntry>>,
    active_turns: Mutex<HashMap<String, Arc<ActiveTurn>>>,
    turns_by_scope: Mutex<HashMap<String, Arc<ActiveTurn>>>,
    session_backends: Mutex<HashMap<String, String>>,
    busy_sessions: Mutex<HashSet<String>>,
    busy_owners: Mutex<HashMap<String, String>>,
    cleaning_sessions: Mutex<HashSet<String>>,
    trace_chains: Mutex<HashMap<String, Vec<String>>>,
    spill_stats_acc: Mutex<(usize, usize)>,
    last_sweep: Mutex<Option<Value>>,
    self_weak: std::sync::Weak<Self>,
}

impl TurnEngine {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cfg: MoltenConfig,
        dir: PathBuf,
        driver: Option<Arc<dyn ReasoningDriver>>,
        gemini_api: Option<GeminiApiClient>,
        book: Arc<BranchBook>,
        task_ledger: Arc<TaskLedger>,
        context_store: Arc<ContextStore>,
        mcp_pool: Option<Arc<McpPoolManager>>,
        trace_recorder: Arc<TraceRecorder>,
        logger: Arc<RequestLogger>,
    ) -> Arc<Self> {
        Self::new_with_secondary(
            cfg,
            dir,
            driver,
            Vec::new(),
            gemini_api,
            book,
            task_ledger,
            context_store,
            mcp_pool,
            trace_recorder,
            logger,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_secondary(
        cfg: MoltenConfig,
        dir: PathBuf,
        driver: Option<Arc<dyn ReasoningDriver>>,
        secondary_drivers: Vec<Arc<dyn ReasoningDriver>>,
        gemini_api: Option<GeminiApiClient>,
        book: Arc<BranchBook>,
        task_ledger: Arc<TaskLedger>,
        context_store: Arc<ContextStore>,
        mcp_pool: Option<Arc<McpPoolManager>>,
        trace_recorder: Arc<TraceRecorder>,
        logger: Arc<RequestLogger>,
    ) -> Arc<Self> {
        let mut backends = Vec::new();
        if let Some(primary) = &driver {
            backends.push(BackendSlot::from_driver(&cfg, &dir, primary.clone(), true));
        }
        for sec in secondary_drivers {
            let is_prim = backends.is_empty();
            backends.push(BackendSlot::from_driver(&cfg, &dir, sec, is_prim));
        }
        Self::new_with_slots(
            cfg,
            dir,
            backends,
            gemini_api,
            book,
            task_ledger,
            context_store,
            mcp_pool,
            trace_recorder,
            logger,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_slots(
        cfg: MoltenConfig,
        dir: PathBuf,
        backends: Vec<Arc<BackendSlot>>,
        gemini_api: Option<GeminiApiClient>,
        book: Arc<BranchBook>,
        task_ledger: Arc<TaskLedger>,
        context_store: Arc<ContextStore>,
        mcp_pool: Option<Arc<McpPoolManager>>,
        trace_recorder: Arc<TraceRecorder>,
        logger: Arc<RequestLogger>,
    ) -> Arc<Self> {
        let saved_cd = read_json::<CooldownFile>(&dir.join("cooldown.json"))
            .filter(|c| c.until > now_ms())
            .map(|c| (c.until, c.reason))
            .unwrap_or_else(|| (0, String::new()));

        let mut initial_sess_backends = HashMap::new();
        for b in book.all() {
            if let Some(bid) = b.backend {
                initial_sess_backends.insert(b.session_id, bid);
            }
        }

        let primary_driver = backends.first().map(|b| b.driver.clone());
        let pool_for_init = mcp_pool.clone();
        let engine = Arc::new_cyclic(|weak| Self {
            cfg,
            dir,
            driver: primary_driver,
            backends,
            gemini_api,
            book,
            task_ledger,
            context_store,
            mcp_pool: pool_for_init,
            trace_recorder,
            logger,
            plane_bindings: Mutex::new(None),
            vault_store: Mutex::new(None),
            interceptor_chain: Mutex::new(None),
            ssh_auth: Mutex::new(None),
            opening_summaries: Mutex::new(HashMap::new()),
            shutting_down: AtomicBool::new(false),
            next_gate_token: AtomicU64::new(1),
            next_start_ms: Mutex::new(0),
            consecutive_failures: AtomicU64::new(0),
            cooldown: Mutex::new(saved_cd),
            models: Mutex::new(Vec::new()),
            last_miss_refresh_ms: AtomicU64::new(0),
            opening_gates: Mutex::new(HashMap::new()),
            active_turns: Mutex::new(HashMap::new()),
            turns_by_scope: Mutex::new(HashMap::new()),
            session_backends: Mutex::new(initial_sess_backends),
            busy_sessions: Mutex::new(HashSet::new()),
            busy_owners: Mutex::new(HashMap::new()),
            cleaning_sessions: Mutex::new(HashSet::new()),
            trace_chains: Mutex::new(HashMap::new()),
            spill_stats_acc: Mutex::new((0, 0)),
            last_sweep: Mutex::new(None),
            self_weak: weak.clone(),
        });

        if let Some(pool) = mcp_pool {
            pool.set_hooks(engine.clone());
        }
        engine
    }

    pub fn set_plane_bindings(&self, bindings: Arc<SessionPlaneBindings>) {
        if let Ok(mut guard) = self.plane_bindings.lock() {
            *guard = Some(bindings);
        }
    }

    pub fn set_vault_store(&self, vault: Arc<SessionVaultStore>) {
        if let Ok(mut guard) = self.vault_store.lock() {
            *guard = Some(vault.clone());
        }
        if let Some(pool) = &self.mcp_pool {
            pool.set_vault_store(vault);
        }
    }

    pub fn set_interceptor_chain(&self, chain: Arc<InterceptorChain>) {
        if let Ok(mut guard) = self.interceptor_chain.lock() {
            *guard = Some(chain.clone());
        }
        if let Some(pool) = &self.mcp_pool {
            pool.set_interceptor_chain(chain);
        }
    }

    pub fn set_ssh_auth(&self, verifier: Arc<molten_core::ssh_auth::SshAuthVerifier>) {
        if let Ok(mut guard) = self.ssh_auth.lock() {
            *guard = Some(verifier);
        }
    }

    pub fn ssh_auth(&self) -> Option<Arc<molten_core::ssh_auth::SshAuthVerifier>> {
        self.ssh_auth.lock().ok().and_then(|g| g.clone())
    }

    pub fn vault_store(&self) -> Option<Arc<SessionVaultStore>> {
        self.vault_store.lock().ok().and_then(|g| g.clone())
    }

    fn stage_session_vault(&self, session_id: &str) -> String {
        let staging = format!("{session_id}::vault-stage");
        if !session_id.is_empty()
            && let Some(vault) = self.vault_store()
        {
            vault.migrate_session(session_id, &staging);
        }
        staging
    }

    fn move_staged_session_vault(&self, staging: &str, target_session_id: &str) {
        if staging.is_empty() || target_session_id.is_empty() || staging == target_session_id {
            return;
        }
        if let Some(vault) = self.vault_store() {
            vault.migrate_session(staging, target_session_id);
            vault.clear_session(staging);
        }
    }

    fn plane_bindings_opt(&self) -> Option<Arc<SessionPlaneBindings>> {
        self.plane_bindings.lock().ok().and_then(|g| g.clone())
    }

    pub fn plane_bindings(&self) -> Arc<SessionPlaneBindings> {
        if let Some(existing) = self.plane_bindings_opt() {
            return existing;
        }
        let fresh = Arc::new(SessionPlaneBindings::new(&self.dir));
        match self.plane_bindings.lock() {
            Ok(mut guard) => {
                if let Some(existing) = guard.as_ref() {
                    return existing.clone();
                }
                *guard = Some(fresh.clone());
                fresh
            }
            Err(_) => fresh,
        }
    }

    pub fn delete_session_runtime(&self, session_id: &str) {
        let sid = session_id.trim();
        if sid.is_empty() {
            return;
        }
        if let Some(pool) = &self.mcp_pool {
            pool.release_live_session(sid, "api_delete");
        }
        if let Some(turn) = self
            .active_turns
            .lock()
            .ok()
            .and_then(|mut at| at.remove(sid))
        {
            let (sc, gk, gt) = {
                let mut inner = turn.inner.lock().expect("turn mutex");
                if let Some(wt) = inner.window_timer.take() {
                    wt.abort();
                }
                inner.aborted = true;
                inner.finished = true;
                inner.suspended = None;
                (
                    inner.scope.clone(),
                    inner.gate_key.clone(),
                    inner.gate_token,
                )
            };
            turn.aborted_flag.store(true, Ordering::Release);
            if let Ok(mut ts) = self.turns_by_scope.lock()
                && ts.get(&sc).is_some_and(|t| Arc::ptr_eq(t, &turn))
            {
                ts.remove(&sc);
            }
            self.release_gate(&gk, gt);
            turn.leg_done_notify.notify_waiters();
            turn.done_notify.notify_waiters();
        }
        if let Ok(mut bs) = self.busy_sessions.lock() {
            bs.remove(sid);
        }
        if let Ok(mut bo) = self.busy_owners.lock() {
            bo.remove(sid);
        }
        if let Ok(mut os) = self.opening_summaries.lock() {
            os.remove(sid);
        }
        if let Ok(mut sb) = self.session_backends.lock() {
            sb.remove(sid);
        }
        if let Ok(mut tc) = self.trace_chains.lock() {
            tc.remove(sid);
        }
    }

    pub fn known_execution_plane_ids(&self) -> Vec<String> {
        if !self.cfg.features.multi_plane {
            return Vec::new();
        }
        let bindings = self.plane_bindings();
        let mut ids: Vec<String> = self
            .plane_templates_with_hints(&bindings, None)
            .into_iter()
            .map(|plane| plane.id)
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    fn resolve_inline_model_plane(
        &self,
        plane_id: &str,
    ) -> Result<ResolvedPlaneTarget, PlaneResolveError> {
        let bindings = self.plane_bindings();
        let templates = self.plane_templates_with_hints(&bindings, Some(plane_id));
        let empty_ws = BTreeMap::new();
        resolve_target_plane(
            Some(plane_id),
            None,
            None,
            None,
            &empty_ws,
            None,
            &templates,
        )
    }

    fn resolve_activation_session_id(&self, selector: &str) -> Result<String, String> {
        let sel = selector.trim();
        if sel.is_empty() {
            return Err(format!("session not found: {selector}"));
        }
        let (active_ids, latest_active): (Vec<String>, Option<(String, i64)>) = {
            let Ok(active) = self.active_turns.lock() else {
                return Err(format!("session not found: {selector}"));
            };
            let mut ids = Vec::new();
            let mut latest: Option<(String, i64)> = None;
            for (sid, turn) in active.iter() {
                let key = sid.trim();
                if key.is_empty() {
                    continue;
                }
                let Ok(inner) = turn.inner.lock() else {
                    continue;
                };
                let inner_sid = inner.session_id.trim();
                let effective = if inner_sid.is_empty() {
                    key.to_string()
                } else {
                    inner_sid.to_string()
                };
                ids.push(key.to_string());
                if effective != key {
                    ids.push(effective.clone());
                }
                if inner.finished && inner.suspended.is_none() {
                    continue;
                }
                let replace = latest.as_ref().is_none_or(|(prev_sid, prev_t0)| {
                    inner.t0 > *prev_t0 || (inner.t0 == *prev_t0 && effective > *prev_sid)
                });
                if replace {
                    latest = Some((effective, inner.t0));
                }
            }
            (ids, latest)
        };
        if sel.eq_ignore_ascii_case("latest") {
            let latest_book = self.book.resolve_session_selector("latest").ok();
            return match (latest_active, latest_book) {
                (Some((sid, t0)), Some(branch)) => {
                    if t0 >= branch.at {
                        Ok(sid)
                    } else {
                        Ok(branch.session_id)
                    }
                }
                (Some((sid, _)), None) => Ok(sid),
                (None, Some(branch)) => Ok(branch.session_id),
                (None, None) => Err(format!("session not found: {selector}")),
            };
        }
        let mut merged = active_ids;
        for branch in self.book.all() {
            let sid = branch.session_id.trim();
            if !sid.is_empty() {
                merged.push(sid.to_string());
            }
        }
        merged.sort();
        merged.dedup();
        if let Some(exact) = merged.iter().find(|sid| sid.as_str() == sel) {
            return Ok(exact.clone());
        }
        let matches: Vec<String> = merged
            .iter()
            .filter(|sid| sid.starts_with(sel))
            .cloned()
            .collect();
        match matches.len() {
            0 => Err(format!("session not found: {selector}")),
            1 => Ok(matches[0].clone()),
            _ => Err(SessionSelectorError::AmbiguousPrefix {
                prefix: sel.to_string(),
                candidates: matches,
            }
            .to_string()),
        }
    }

    pub fn activate_session(&self, selector: &str) -> Result<SessionActivationOutcome, String> {
        let sid = self.resolve_activation_session_id(selector)?;
        let mut preempted_in_flight = false;
        let mut cleared_pending_suspend = 0usize;
        let turn_opt = if let Ok(mut at) = self.active_turns.lock() {
            match at.remove(&sid) {
                Some(turn) => Some(turn),
                None => {
                    let key = at
                        .iter()
                        .find(|(_, turn)| {
                            turn.inner
                                .lock()
                                .map(|inner| inner.session_id.as_str() == sid.as_str())
                                .unwrap_or(false)
                        })
                        .map(|(key, _)| key.clone());
                    key.and_then(|key| at.remove(&key))
                }
            }
        } else {
            None
        };
        if let Some(turn) = turn_opt {
            let (_scope, gate_key, gate_token, sink_opt, parked) = {
                let mut inner = turn.inner.lock().expect("turn mutex");
                if let Some(timer) = inner.window_timer.take() {
                    timer.abort();
                }
                if let Some(intr) = inner.interrupt.as_mut()
                    && let Some(timer) = intr.timer.take()
                {
                    timer.abort();
                }
                preempted_in_flight = inner.suspended.is_none() && !inner.finished;
                let mut parked: Vec<Arc<ParkedMcpCall>> = inner
                    .suspended
                    .take()
                    .map(|suspended| suspended.calls)
                    .unwrap_or_default();
                parked.append(&mut inner.pending);
                cleared_pending_suspend = parked.len();
                inner.activation_preempted = true;
                inner.superseded = true;
                inner.aborted = true;
                inner.finished = true;
                let sink_opt = inner.sink.take();
                (
                    inner.scope.clone(),
                    inner.gate_key.clone(),
                    inner.gate_token,
                    sink_opt,
                    parked,
                )
            };
            turn.aborted_flag.store(true, Ordering::Release);
            if let Some(sink) = sink_opt
                && let Ok(mut s) = sink.lock()
            {
                if preempted_in_flight {
                    s.send_preempted_conflict();
                } else {
                    s.mark_aborted();
                }
            }
            if let Some(pool) = &self.mcp_pool {
                for call in parked {
                    pool.answer_call(
                        &call,
                        "session activated by another control client",
                        true,
                        Vec::new(),
                    );
                }
            }
            if let Some(driver) = self.driver_for_session(&sid) {
                driver.cancel(&sid);
            }
            if let Ok(mut by_scope) = self.turns_by_scope.lock() {
                by_scope.retain(|_, scoped| !Arc::ptr_eq(scoped, &turn));
            }
            self.release_gate(&gate_key, gate_token);
            turn.leg_done_notify.notify_waiters();
            turn.done_notify.notify_waiters();
        }
        if let Ok(mut busy) = self.busy_sessions.lock() {
            busy.remove(&sid);
        }
        if let Ok(mut owners) = self.busy_owners.lock() {
            owners.remove(&sid);
        }
        if let Ok(mut gates) = self.opening_gates.lock() {
            let attach_key = format!("attach:{sid}");
            if let Some(entry) = gates.get(&attach_key) {
                entry.aborted.store(true, Ordering::Release);
                entry.notify.notify_waiters();
            }
            if let Some(entry) = gates.remove(&attach_key) {
                entry.notify.notify_waiters();
            }
        }
        self.logger.record(json!({
            "rid": "-",
            "how": "session_activate",
            "status": 0,
            "session": sid,
            "preempted_in_flight": preempted_in_flight,
            "cleared_pending_suspend": cleared_pending_suspend,
        }));
        Ok(SessionActivationOutcome {
            session_id: sid,
            activated: true,
            preempted_in_flight,
            cleared_pending_suspend,
        })
    }

    fn interceptor_chain_opt(&self) -> Option<Arc<InterceptorChain>> {
        self.interceptor_chain.lock().ok().and_then(|g| g.clone())
    }

    fn plane_templates_with_hints(
        &self,
        bindings: &SessionPlaneBindings,
        header_plane_ids: Option<&str>,
    ) -> Vec<ExecutionPlaneSpec> {
        let mut out = self.cfg.execution_planes.clone();
        for spec in bindings.templates() {
            match out.iter_mut().find(|existing| existing.id == spec.id) {
                Some(slot) => *slot = spec,
                None => out.push(spec),
            }
        }
        let mut ensure_base = |plane_id: &str| {
            let id = plane_id.trim();
            if !id.is_empty() && !out.iter().any(|existing| existing.id == id) {
                out.push(ExecutionPlaneSpec {
                    id: id.to_string(),
                    description: String::new(),
                    params: Map::new(),
                    inject_plane_key: true,
                });
            }
        };
        for endpoint in &self.cfg.plane_endpoints {
            ensure_base(&endpoint.plane_id);
        }
        if let Some(fabric) = self
            .mcp_pool
            .as_ref()
            .and_then(|pool| pool.execution_fabric())
        {
            for worker in fabric.active_workers() {
                ensure_base(&worker.plane_id);
            }
            if let Some(raw) = header_plane_ids {
                for id in raw.split(',').map(str::trim).filter(|id| !id.is_empty()) {
                    if fabric.has_fabric_target(id) {
                        ensure_base(id);
                    }
                }
            }
        }
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    fn merged_workspace_bindings(
        &self,
        bindings: &SessionPlaneBindings,
    ) -> BTreeMap<String, String> {
        let mut map = self.cfg.normalized_workspace_planes();
        for (ws, plane_id) in bindings.workspace_bindings() {
            if let Some(norm) = normalize_workspace_path(&ws) {
                map.insert(norm, plane_id);
            }
        }
        map
    }

    fn global_default_plane(&self, bindings: &SessionPlaneBindings) -> Option<String> {
        bindings
            .default_plane()
            .or_else(|| self.cfg.normalized_default_plane())
    }

    fn resolve_header_plane(
        &self,
        headers: &BTreeMap<String, String>,
    ) -> Option<Result<ResolvedPlaneTarget, PlaneResolveError>> {
        let json_header = header_value(headers, MOLTEN_PLANES_JSON_HEADER);
        let ids_header = header_value(headers, MOLTEN_PLANES_HEADER);
        let has_header = json_header.is_some_and(|value| !value.trim().is_empty())
            || ids_header.is_some_and(|value| !value.trim().is_empty());
        if !has_header {
            return None;
        }
        let bindings = self.plane_bindings();
        let templates = self.plane_templates_with_hints(&bindings, ids_header);
        let empty_ws = BTreeMap::new();
        Some(
            resolve_target_plane(
                ids_header,
                json_header,
                None,
                None,
                &empty_ws,
                None,
                &templates,
            )
            .map(|resolved| apply_client_mcp_header(resolved, headers)),
        )
    }

    fn resolve_turn_plane(
        &self,
        headers: &BTreeMap<String, String>,
        header_plane: Option<&ResolvedPlaneTarget>,
        session_id: Option<&str>,
        client_session_fp: &str,
        workspace: Option<&str>,
    ) -> Result<ResolvedPlaneTarget, PlaneResolveError> {
        if let Some(resolved) = header_plane {
            return Ok(apply_client_mcp_header(resolved.clone(), headers));
        }
        let bindings = self.plane_bindings();
        let templates = self.plane_templates_with_hints(&bindings, None);
        let session_bound: Option<Vec<ExecutionPlaneSpec>> = session_id
            .and_then(|sid| self.book.plane_binding(sid))
            .map(|record| record.execution_planes)
            .filter(|list| !list.is_empty())
            .or_else(|| {
                session_id
                    .and_then(|sid| bindings.session_binding(sid))
                    .filter(|list| !list.is_empty())
            })
            .or_else(|| {
                (!client_session_fp.is_empty())
                    .then(|| {
                        self.book
                            .plane_binding_for_client(client_session_fp)
                            .map(|record| record.execution_planes)
                            .filter(|list| !list.is_empty())
                    })
                    .flatten()
            });
        let workspace_bindings = self.merged_workspace_bindings(&bindings);
        let default_plane_id = self.global_default_plane(&bindings);
        resolve_target_plane(
            None,
            None,
            session_bound.as_deref(),
            workspace,
            &workspace_bindings,
            default_plane_id.as_deref(),
            &templates,
        )
        .map(|resolved| apply_client_mcp_header(resolved, headers))
    }

    fn record_explicit_session_plane(
        &self,
        session_id: &str,
        client_session_fp: &str,
        plane: &ExecutionPlaneSpec,
    ) {
        if session_id.is_empty() {
            return;
        }
        let planes = std::slice::from_ref(plane);
        let fp = (!client_session_fp.is_empty()).then_some(client_session_fp);
        let _ = self.book.set_plane_binding(session_id, fp, planes);
        let _ = self
            .plane_bindings()
            .set_session_binding(session_id, planes);
    }

    fn forget_plane_binding(&self, session_id: &str) {
        if session_id.is_empty() {
            return;
        }
        let _ = self.book.clear_plane_binding(session_id);
        if let Some(bindings) = self.plane_bindings_opt() {
            let _ = bindings.clear_session_binding(session_id);
        }
    }

    fn execution_planes_health(&self) -> Value {
        let bindings = self
            .plane_bindings_opt()
            .unwrap_or_else(|| Arc::new(SessionPlaneBindings::new(&self.dir)));
        let static_planes = &self.cfg.execution_planes;
        let dynamic = bindings.templates();
        let mut merged: BTreeMap<String, Value> = BTreeMap::new();
        for plane in static_planes {
            merged.insert(
                plane.id.clone(),
                json!({
                    "id": plane.id,
                    "description": plane.description,
                    "injectPlaneKey": plane.inject_plane_key,
                    "paramKeys": plane.params.keys().cloned().collect::<Vec<_>>(),
                    "source": "static",
                }),
            );
        }
        for plane in &dynamic {
            merged.insert(
                plane.id.clone(),
                json!({
                    "id": plane.id,
                    "description": plane.description,
                    "injectPlaneKey": plane.inject_plane_key,
                    "paramKeys": plane.params.keys().cloned().collect::<Vec<_>>(),
                    "source": "dynamic",
                }),
            );
        }
        let templates: Vec<Value> = merged.into_values().collect();
        let session_bindings = bindings.session_bindings().len();
        let workspace_bindings = self.merged_workspace_bindings(&bindings).len();
        let mut live_bound = 0usize;
        if let Some(pool) = &self.mcp_pool {
            for sid in pool.get_session_ids() {
                if pool.live_planes_fp(&sid).is_some() {
                    live_bound += 1;
                }
            }
        }
        let default_plane = self.global_default_plane(&bindings);
        json!({
            "templates": templates,
            "staticCount": static_planes.len(),
            "dynamicCount": dynamic.len(),
            "sessionBindings": session_bindings,
            "workspaceBindings": workspace_bindings,
            "liveBoundSessions": live_bound,
            "defaultPlane": default_plane,
        })
    }

    fn interceptors_health(&self) -> Value {
        match self.interceptor_chain_opt() {
            Some(chain) => {
                serde_json::to_value(chain.stats_snapshot()).unwrap_or_else(|_| json!({}))
            }
            None => json!({
                "interceptors": 0,
                "calls": 0,
                "shortCircuits": 0,
                "results": 0,
                "mutations": 0,
            }),
        }
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    pub fn is_cooling_down(&self) -> Option<(i64, String)> {
        if let Some(first) = self.backends.first() {
            return first.is_cooling_down();
        }
        let g = self.cooldown.lock().ok()?;
        let now = now_ms();
        (g.0 > now).then(|| (g.0 - now, g.1.clone()))
    }

    pub fn cool_down(&self, ms: i64, reason: &str) {
        if let Some(first) = self.backends.first() {
            first.cool_down(&self.dir, ms, reason);
            return;
        }
        let until = now_ms() + ms;
        if let Ok(mut g) = self.cooldown.lock()
            && until > g.0
        {
            *g = (until, reason.to_string());
        }
        let _ = write_json_atomic(
            &self.dir.join("cooldown.json"),
            &CooldownFile {
                until,
                reason: reason.to_string(),
                at: now_ms(),
            },
        );
    }

    pub fn record_upstream_success(&self) {
        if let Some(first) = self.backends.first() {
            first.record_success();
            return;
        }
        self.consecutive_failures.store(0, Ordering::Relaxed);
    }

    pub fn record_upstream_failure(&self) {
        if let Some(first) = self.backends.first() {
            first.record_failure(&self.dir);
            return;
        }
        let prev = self.consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1;
        if prev >= 3 {
            self.cool_down(60_000, "upstream_errors");
            self.consecutive_failures.store(0, Ordering::Relaxed);
        }
    }

    fn record_session_backend(&self, session_id: &str, backend_id: &str) {
        if !session_id.is_empty()
            && !backend_id.is_empty()
            && let Ok(mut sb) = self.session_backends.lock()
        {
            sb.insert(session_id.to_string(), backend_id.to_string());
        }
    }

    pub fn backend_by_id(&self, backend_id: &str) -> Option<Arc<BackendSlot>> {
        self.backends
            .iter()
            .find(|b| b.id == backend_id)
            .cloned()
            .or_else(|| self.backends.first().cloned())
    }

    pub fn backend_for_session(&self, session_id: &str) -> Option<Arc<BackendSlot>> {
        let bid = self
            .session_backends
            .lock()
            .ok()
            .and_then(|sb| sb.get(session_id).cloned());
        match bid {
            Some(id) => self.backend_by_id(&id),
            None => self.backends.first().cloned(),
        }
    }

    pub fn driver_for_session(&self, session_id: &str) -> Option<Arc<dyn ReasoningDriver>> {
        self.backend_for_session(session_id)
            .map(|b| b.driver.clone())
            .or_else(|| self.driver.clone())
    }

    pub async fn reserve_start(&self) -> bool {
        let now = now_ms();
        let wait_ms = {
            let mut g = self.next_start_ms.lock().expect("rate mutex");
            let start = now.max(*g);
            let jitter = if self.cfg.jitter_ms > 0 {
                rand::thread_rng().gen_range(0..self.cfg.jitter_ms) as i64
            } else {
                0
            };
            *g = start + self.cfg.min_interval_ms as i64 + jitter;
            let diff = start - now;
            if diff > self.cfg.queue_timeout_ms as i64 {
                return false;
            }
            diff
        };
        if wait_ms > 0 {
            tokio::time::sleep(Duration::from_millis(wait_ms as u64)).await;
        }
        true
    }

    pub fn get_models(&self) -> Vec<ModelEntry> {
        if self.backends.is_empty() {
            return self.models.lock().map(|g| g.clone()).unwrap_or_default();
        }
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for slot in &self.backends {
            for m in slot.get_models() {
                if seen.insert(m.id.clone()) {
                    out.push(m);
                }
            }
        }
        out
    }

    pub fn get_models_by_backend(&self) -> Vec<(String, Vec<ModelEntry>)> {
        self.backends
            .iter()
            .map(|slot| (slot.id.clone(), slot.get_models()))
            .collect()
    }

    pub fn set_models(&self, list: Vec<ModelEntry>) {
        if let Some(first) = self.backends.first() {
            first.set_models(list);
            return;
        }
        if let Ok(mut g) = self.models.lock() {
            *g = list;
        }
    }

    pub fn resolve_backend_model(
        &self,
        requested: &str,
        explicit_effort: Option<&str>,
    ) -> Option<(Arc<BackendSlot>, ResolvedModel)> {
        let trimmed = requested.trim();
        if trimmed.is_empty() {
            return None;
        }
        let stripped = trimmed.strip_prefix("molten/").unwrap_or(trimmed);
        for slot in &self.backends {
            let slash_prefix = format!("{}/", slot.id);
            let colon_prefix = format!("{}:", slot.id);
            if let Some(rest) = stripped
                .strip_prefix(&slash_prefix)
                .or_else(|| stripped.strip_prefix(&colon_prefix))
            {
                return resolve_model_for_slot(slot, rest, explicit_effort)
                    .map(|m| (slot.clone(), m));
            }
        }
        for slot in &self.backends {
            if let Some(m) = resolve_model_for_slot(slot, stripped, explicit_effort) {
                return Some((slot.clone(), m));
            }
        }
        None
    }

    fn resolve_failover_candidates(
        &self,
        primary: &Arc<BackendSlot>,
        requested_model: &str,
        explicit_effort: Option<&str>,
    ) -> Vec<(Arc<BackendSlot>, ResolvedModel)> {
        let mut out = Vec::new();
        let mut visited: HashSet<String> = HashSet::new();
        visited.insert(primary.id.clone());
        let mut queue: VecDeque<String> = primary.fallback_slots.iter().cloned().collect();
        while let Some(target_id) = queue.pop_front() {
            if !visited.insert(target_id.clone()) {
                continue;
            }
            let Some(slot) = self.backends.iter().find(|s| s.id == target_id).cloned() else {
                continue;
            };
            for next in &slot.fallback_slots {
                if !visited.contains(next) {
                    queue.push_back(next.clone());
                }
            }
            if slot.is_cooling_down().is_some() {
                continue;
            }
            let resolved = resolve_model_for_slot(&slot, requested_model, explicit_effort)
                .or_else(|| fallback_model_for_slot(&slot));
            if let Some(model) = resolved {
                out.push((slot, model));
            }
        }
        out
    }

    #[allow(clippy::too_many_arguments)]
    fn adopt_switched_session(
        &self,
        act: &Arc<ActiveTurn>,
        sink: &Arc<Mutex<TurnSink>>,
        old_session_id: &str,
        slot: &Arc<BackendSlot>,
        model: &ResolvedModel,
        session_id: &str,
        turn: &BuiltTurn,
        resolved_plane: &ResolvedPlaneTarget,
        had_explicit_plane_binding: bool,
        workspace: Option<&str>,
        cp: &molten_mcp::tools::ControlPlaneSnapshot,
        saved_client_fp: &str,
        why: &str,
    ) {
        if !old_session_id.is_empty() && old_session_id != session_id {
            if let Some(vault) = self.vault_store() {
                vault.migrate_session(old_session_id, session_id);
            }
            let staging = format!("{old_session_id}::vault-stage");
            self.move_staged_session_vault(&staging, session_id);
            if let Ok(mut at) = self.active_turns.lock()
                && at.get(old_session_id).is_some_and(|t| Arc::ptr_eq(t, act))
            {
                at.remove(old_session_id);
            }
            if let Ok(mut bs) = self.busy_sessions.lock() {
                bs.remove(old_session_id);
            }
            if let Ok(mut bo) = self.busy_owners.lock() {
                bo.remove(old_session_id);
            }
            if let Ok(mut os) = self.opening_summaries.lock() {
                os.remove(old_session_id);
            }
        }
        if !saved_client_fp.is_empty()
            && !session_id.is_empty()
            && let Ok(mut bo) = self.busy_owners.lock()
        {
            bo.insert(session_id.to_string(), saved_client_fp.to_string());
        }
        if let Ok(mut inner) = act.inner.lock() {
            inner.session_id = session_id.to_string();
            inner.backend_id = slot.id.clone();
            inner.model = model.id.clone();
            inner.instructions_fp = turn.instructions_fp.clone();
            inner.control_plane_fp = cp.fp.clone();
            inner.thought.clear();
            inner.base_log.insert("backend".into(), json!(slot.id));
            inner.base_log.insert("model".into(), json!(model.id));
            inner.base_log.insert("session".into(), json!(session_id));
            if why == "session-rebuild" {
                inner.base_log.insert("how".into(), json!("branch"));
            }
            inner.base_log.insert("why".into(), json!(why));
            inner.base_log.insert("start".into(), json!(0));
            inner.base_log.insert("sent".into(), json!(turn.stats.sent));
            inner
                .base_log
                .insert("bytes".into(), json!(turn.stats.bytes));
            inner
                .base_log
                .insert("prompt_bytes".into(), json!(turn.stats.bytes));
            inner
                .base_log
                .insert("dropped_blocks".into(), json!(turn.stats.dropped_blocks));
            inner
                .base_log
                .insert("images".into(), json!(turn.stats.images));
        }
        if let Some(ws) = workspace {
            self.book.set_session_workspace(session_id, ws);
        }
        if (resolved_plane.source == PlaneRouteSource::SessionBinding || had_explicit_plane_binding)
            && let Some(spec) = resolved_plane.plane.as_ref()
        {
            self.record_explicit_session_plane(session_id, saved_client_fp, spec);
        }
        set_sink_session_headers(
            sink,
            session_id,
            &slot.id,
            resolved_plane.plane.as_ref().map(|p| p.id.as_str()),
        );
    }

    #[allow(clippy::too_many_arguments)]
    async fn attempt_failover_switch(
        self: &Arc<Self>,
        failed_slot: &Arc<BackendSlot>,
        failed_err: &DriverError,
        old_session_id: &str,
        candidates: &mut std::vec::IntoIter<(Arc<BackendSlot>, ResolvedModel)>,
        prior_transcript: &[Value],
        body: &Value,
        zero_prefix_attach: bool,
        target_plane: Option<&ExecutionPlaneSpec>,
        budgets: &MediaBudgets,
        runtime_hint: bool,
        context_block_available: bool,
        aborted_flag: &AtomicBool,
        rid: &str,
        mcp_pool: &Arc<McpPoolManager>,
    ) -> FailoverSwitchOutcome {
        if candidates.len() == 0 {
            return FailoverSwitchOutcome::Exhausted;
        }
        failed_slot.cool_down(&self.dir, FAILOVER_COOLDOWN_MS, failed_err.kind_str());
        let vault_staging =
            (!old_session_id.is_empty()).then(|| self.stage_session_vault(old_session_id));
        if !old_session_id.is_empty() {
            if let Ok(mut bs) = self.busy_sessions.lock() {
                bs.remove(old_session_id);
            }
            mcp_pool.release_live_session(old_session_id, "failover");
        }
        let full_body =
            synthesize_full_body_from_transcript(body, prior_transcript, zero_prefix_attach);
        for (alt_slot, alt_model) in candidates.by_ref() {
            let alt_cp = control_plane_for(&full_body, alt_slot.mcp_only);
            let alt_turn = build_turn(
                &full_body,
                &TurnBuildOptions {
                    first: true,
                    start: 0,
                    include_assistant: true,
                    control_plane: alt_cp.text.clone(),
                    control_plane_fp: Some(alt_cp.fp.clone()),
                    runtime_hint,
                    context_block_available,
                    ..Default::default()
                },
                budgets,
            )
            .await;
            if alt_turn.blocks.is_empty() {
                continue;
            }
            match self
                .open_stateful_session(
                    &alt_slot,
                    &full_body,
                    target_plane,
                    &alt_cp,
                    &alt_model.id,
                    None,
                    aborted_flag,
                    rid,
                )
                .await
            {
                Ok(new_session_id) => {
                    return FailoverSwitchOutcome::Switched(Box::new(FailoverSwitchedContext {
                        slot: alt_slot,
                        model: alt_model,
                        session_id: new_session_id,
                        turn: alt_turn,
                        control_plane: alt_cp,
                    }));
                }
                Err(open_err) => {
                    if open_err.is_failover_eligible() {
                        alt_slot.cool_down(&self.dir, FAILOVER_COOLDOWN_MS, open_err.kind_str());
                        continue;
                    }
                    if let Some(staging) = vault_staging.as_deref() {
                        self.move_staged_session_vault(staging, old_session_id);
                    }
                    return FailoverSwitchOutcome::Fatal(open_err);
                }
            }
        }
        if let Some(staging) = vault_staging.as_deref() {
            self.move_staged_session_vault(staging, old_session_id);
        }
        FailoverSwitchOutcome::Exhausted
    }

    pub async fn refresh_models(&self) -> Result<(), String> {
        if !self.backends.is_empty() {
            let mut errors = Vec::new();
            for slot in &self.backends {
                match slot.driver.list_models().await {
                    Ok(fresh) if !fresh.is_empty() => {
                        slot.set_models(fresh);
                    }
                    Ok(_) => errors.push(format!("{}: empty model list", slot.id)),
                    Err(e) => errors.push(format!("{}: {e}", slot.id)),
                }
            }
            if errors.is_empty() {
                return Ok(());
            }
            return Err(errors.join("; "));
        }
        if let Some(api) = &self.gemini_api {
            match api.list_models().await {
                Ok(ids) if !ids.is_empty() => {
                    let entries = ids
                        .into_iter()
                        .map(|id| ModelEntry {
                            name: id.clone(),
                            id,
                        })
                        .collect();
                    self.set_models(entries);
                    return Ok(());
                }
                Ok(_) => return Err("empty model list".to_string()),
                Err(e) => return Err(e.to_string()),
            }
        }
        Err("no upstream driver configured".to_string())
    }

    pub async fn ensure_driver_ready(self: &Arc<Self>) -> Result<Vec<ModelEntry>, DriverError> {
        if self.backends.is_empty() {
            return Ok(self.get_models());
        }
        for slot in &self.backends {
            slot.driver.ensure_ready().await?;
            if let Ok(list) = slot.driver.list_models().await
                && !list.is_empty()
            {
                slot.set_models(list);
                continue;
            }
            let opened = slot
                .driver
                .new_session(SessionOpenOptions::default())
                .await?;
            self.record_session_backend(&opened.session_id, &slot.id);
            if !opened.models.is_empty() {
                slot.set_models(opened.models);
            }
            self.discard_session(opened.session_id);
        }
        Ok(self.get_models())
    }

    pub fn discard_session(self: &Arc<Self>, session_id: String) {
        if session_id.is_empty() {
            return;
        }
        if let Ok(mut tc) = self.trace_chains.lock() {
            tc.remove(&session_id);
        }
        if let Ok(mut os) = self.opening_summaries.lock() {
            os.remove(&session_id);
        }
        self.forget_plane_binding(&session_id);
        self.context_store.delete_kept_reply(&session_id);
        self.context_store.remove_context_dir(&session_id);
        if let Some(pool) = &self.mcp_pool {
            pool.detach_session_mcp(&session_id);
        }
        if let Ok(mut at) = self.active_turns.lock()
            && let Some(turn) = at.remove(&session_id)
        {
            turn.done_notify.notify_waiters();
        }
        let driver_opt = self.driver_for_session(&session_id);
        let should_clean = self
            .cleaning_sessions
            .lock()
            .map(|mut c| c.insert(session_id.clone()))
            .unwrap_or(false);
        if !should_clean {
            return;
        }
        let this = self.clone();
        tokio::spawn(async move {
            let mut cleaned = false;
            if let Some(driver) = &driver_opt {
                driver.close_session(&session_id, 10_000).await;
                cleaned = driver.clean_saved_session(&session_id).await;
            }
            if let Ok(mut sb) = this.session_backends.lock() {
                sb.remove(&session_id);
            }
            this.logger.record(json!({
                "rid": "-",
                "how": "session_discarded",
                "status": 0,
                "session": session_id,
                "cleaned": cleaned,
            }));
            if let Ok(mut c) = this.cleaning_sessions.lock() {
                c.remove(&session_id);
            }
        });
    }

    fn has_committed_branch(&self, session_id: &str) -> bool {
        !session_id.is_empty() && self.book.all().iter().any(|b| b.session_id == session_id)
    }

    fn discard_failed_turn_session(self: &Arc<Self>, session_id: String, owner: &Arc<ActiveTurn>) {
        if session_id.is_empty() {
            return;
        }
        let activation_preempted = owner
            .inner
            .lock()
            .map(|inner| inner.activation_preempted)
            .unwrap_or(false);
        if activation_preempted {
            return;
        }
        if !self.has_committed_branch(&session_id) {
            self.book.drop_session(&session_id);
            self.discard_session(session_id);
            return;
        }
        let claimed_by_other = self
            .active_turns
            .lock()
            .ok()
            .and_then(|at| at.get(&session_id).cloned())
            .is_some_and(|current| !Arc::ptr_eq(&current, owner));
        if claimed_by_other {
            return;
        }
        self.close_dirty_turn_session(session_id);
    }

    fn close_dirty_turn_session(self: &Arc<Self>, session_id: String) {
        if let Some(pool) = &self.mcp_pool {
            pool.detach_session_mcp(&session_id);
        }
        if let Ok(mut at) = self.active_turns.lock()
            && let Some(turn) = at.remove(&session_id)
        {
            turn.done_notify.notify_waiters();
        }
        let driver_opt = self.driver_for_session(&session_id);
        if let Ok(mut sb) = self.session_backends.lock() {
            sb.remove(&session_id);
        }
        let should_clean = self
            .cleaning_sessions
            .lock()
            .map(|mut c| c.insert(session_id.clone()))
            .unwrap_or(false);
        if !should_clean {
            return;
        }
        let this = self.clone();
        tokio::spawn(async move {
            let mut cleaned = false;
            if let Some(driver) = &driver_opt {
                driver.close_session(&session_id, 10_000).await;
                cleaned = driver.clean_saved_session(&session_id).await;
            }
            this.logger.record(json!({
                "rid": "-",
                "how": "turn_session_closed",
                "status": 0,
                "session": session_id,
                "cleaned": cleaned,
            }));
            if let Ok(mut c) = this.cleaning_sessions.lock() {
                c.remove(&session_id);
            }
        });
    }

    fn release_gate(&self, key: &str, token: u64) {
        if key.is_empty() {
            return;
        }
        if let Ok(mut gates) = self.opening_gates.lock()
            && gates.get(key).is_some_and(|g| g.token == token)
            && let Some(removed) = gates.remove(key)
        {
            removed.notify.notify_waiters();
        }
    }

    async fn acquire_gate(
        &self,
        key: &str,
        client_aborted: &Arc<AtomicBool>,
    ) -> Result<(u64, Arc<AtomicBool>), &'static str> {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(self.cfg.abort_wait_ms);
        loop {
            let existing_opt = self
                .opening_gates
                .lock()
                .ok()
                .and_then(|g| g.get(key).cloned());
            let Some(existing) = existing_opt else {
                break;
            };
            if !existing.aborted.load(Ordering::Acquire) {
                return Err("busy");
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err("busy");
            }
            if client_aborted.load(Ordering::Acquire) {
                return Err("client_gone");
            }
            let notified = existing.notify.notified();
            let _ = tokio::time::timeout((deadline - now).min(Duration::from_millis(50)), notified)
                .await;
        }
        if client_aborted.load(Ordering::Acquire) {
            return Err("client_gone");
        }
        let token = self.next_gate_token.fetch_add(1, Ordering::Relaxed);
        let entry = GateEntry {
            token,
            aborted: client_aborted.clone(),
            notify: Arc::new(Notify::new()),
        };
        if let Ok(mut gates) = self.opening_gates.lock() {
            gates.insert(key.to_string(), entry.clone());
        }
        Ok((token, entry.aborted))
    }

    fn mcp_window_bounds(&self) -> (u64, u64) {
        if let Some(explicit) = self.cfg.acp.mcp_tool_window_ms {
            (explicit, explicit)
        } else {
            (50, 25)
        }
    }

    fn schedule_window_flush(self: &Arc<Self>, turn: &Arc<ActiveTurn>) {
        let (window_ms, quiet_ms) = self.mcp_window_bounds();
        let mut inner = turn.inner.lock().expect("turn mutex");
        if inner.sink.is_none() || inner.suspended.is_some() || inner.pending.is_empty() {
            return;
        }
        let now = now_ms();
        if inner.window_deadline_ms == 0 {
            inner.window_deadline_ms = now + window_ms as i64;
        }
        if let Some(prev_timer) = inner.window_timer.take() {
            prev_timer.abort();
        }
        let rem = (inner.window_deadline_ms - now).max(0) as u64;
        let delay = quiet_ms.min(rem);
        let this = self.clone();
        let turn_weak = Arc::downgrade(turn);
        inner.window_timer = Some(tokio::spawn(async move {
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            if let Some(t) = turn_weak.upgrade() {
                this.suspend_turn(&t);
            }
        }));
    }

    fn suspend_turn(&self, turn: &Arc<ActiveTurn>) {
        let (calls, payload, usage, sink_opt, gate_key, gate_token, log_val) = {
            let mut inner = turn.inner.lock().expect("turn mutex");
            if inner.sink.is_none() || inner.suspended.is_some() || inner.pending.is_empty() {
                return;
            }
            if let Some(timer) = inner.window_timer.take() {
                timer.abort();
            }
            inner.window_deadline_ms = 0;
            let live_calls: Vec<Arc<ParkedMcpCall>> =
                inner.pending.drain(..).filter(|c| c.is_live()).collect();
            if live_calls.is_empty() {
                return;
            }
            if inner.aborted || inner.superseded || inner.mcp_orphaned || inner.shutting_down {
                let pool = self.mcp_pool.clone();
                drop(inner);
                if let Some(p) = pool {
                    for c in live_calls {
                        p.answer_call(&c, "turn was cancelled", true, Vec::new());
                    }
                }
                return;
            }
            let payload: Vec<Value> = live_calls
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    json!({
                        "index": i,
                        "id": c.openai_id,
                        "type": "function",
                        "function": {
                            "name": c.name,
                            "arguments": c.args.to_string(),
                        }
                    })
                })
                .collect();
            let thought = (!inner.thought.is_empty()).then_some(inner.thought.as_str());
            let usage = window_usage(inner.window_tokens, None, None, thought, Some(&payload));
            inner.checkpoint = Some(CheckpointState {
                items: inner.latest_count,
                turn_items: inner.latest_turn_items,
                chain: inner.latest_chain_tail.clone(),
            });
            inner.tool_suspended = true;
            let round = inner.rounds;
            let stream = inner
                .sink
                .as_ref()
                .and_then(|s| s.lock().ok().map(|g| g.stream))
                .unwrap_or(false);
            let mut log_map = inner.base_log.clone();
            log_map.insert("how".into(), json!("tool_suspend"));
            log_map.insert("status".into(), json!(200));
            log_map.insert("ms".into(), json!(now_ms() - inner.t0));
            log_map.insert("stream".into(), json!(stream));
            log_map.insert("round".into(), json!(round));
            log_map.insert("calls".into(), json!(live_calls.len()));
            log_map.insert("usage".into(), usage.clone());

            inner.suspended = Some(SuspendedState {
                calls: live_calls.clone(),
                payload: payload.clone(),
                usage: usage.clone(),
                request_turn_items: inner.latest_turn_items,
                request_chain: inner.latest_chain_tail.clone(),
                round,
            });
            let sink_opt = inner.sink.take();
            (
                live_calls,
                payload,
                usage,
                sink_opt,
                inner.gate_key.clone(),
                inner.gate_token,
                Value::Object(log_map),
            )
        };
        let _ = calls;
        self.release_gate(&gate_key, gate_token);
        turn.leg_done_notify.notify_waiters();
        self.logger.record(log_val);
        if let Some(sink_arc) = sink_opt
            && let Ok(mut sink) = sink_arc.lock()
        {
            sink.finish_tool_calls(&payload, None, &usage);
        }
    }

    fn orphan_suspended_turn(&self, turn: &Arc<ActiveTurn>) {
        let (sid, scope, parked, model, round) = {
            let mut inner = turn.inner.lock().expect("turn mutex");
            if inner.mcp_orphaned || inner.superseded {
                return;
            }
            inner.mcp_orphaned = true;
            inner.aborted = true;
            turn.aborted_flag.store(true, Ordering::Release);
            if let Some(t) = inner.window_timer.take() {
                t.abort();
            }
            let susp = inner.suspended.take();
            let round = susp.as_ref().map(|s| s.round).unwrap_or(inner.rounds);
            let mut parked = susp.map(|s| s.calls).unwrap_or_default();
            parked.append(&mut inner.pending);
            (
                inner.session_id.clone(),
                inner.scope.clone(),
                parked,
                inner.model.clone(),
                round,
            )
        };
        if let Ok(mut at) = self.active_turns.lock()
            && at.get(&sid).is_some_and(|t| Arc::ptr_eq(t, turn))
        {
            at.remove(&sid);
        }
        if let Ok(mut sc) = self.turns_by_scope.lock()
            && sc.get(&scope).is_some_and(|t| Arc::ptr_eq(t, turn))
        {
            sc.remove(&scope);
        }
        if !sid.is_empty() && !self.has_committed_branch(&sid) {
            self.book.drop_session(&sid);
        }
        if let Some(pool) = &self.mcp_pool {
            for call in parked {
                pool.answer_call(&call, "suspended turn timed out", true, Vec::new());
            }
        }
        if !sid.is_empty()
            && let Some(driver) = self.driver_for_session(&sid)
        {
            driver.cancel(&sid);
        }
        self.logger.record(json!({
            "rid": "-",
            "model": model,
            "how": "tool_orphan",
            "status": 0,
            "session": sid,
            "round": round,
        }));
    }

    fn supersede_suspended_turn(&self, turn: &Arc<ActiveTurn>, rid: &str, model_id: &str) {
        let (sid, scope, parked, round) = {
            let mut inner = turn.inner.lock().expect("turn mutex");
            inner.superseded = true;
            inner.aborted = true;
            turn.aborted_flag.store(true, Ordering::Release);
            if let Some(t) = inner.window_timer.take() {
                t.abort();
            }
            let susp = inner.suspended.take();
            let round = susp.as_ref().map(|s| s.round).unwrap_or(inner.rounds);
            let mut parked = susp.map(|s| s.calls).unwrap_or_default();
            parked.append(&mut inner.pending);
            (inner.session_id.clone(), inner.scope.clone(), parked, round)
        };
        if let Ok(mut at) = self.active_turns.lock()
            && at.get(&sid).is_some_and(|t| Arc::ptr_eq(t, turn))
        {
            at.remove(&sid);
        }
        if let Ok(mut sc) = self.turns_by_scope.lock()
            && sc.get(&scope).is_some_and(|t| Arc::ptr_eq(t, turn))
        {
            sc.remove(&scope);
        }
        if !sid.is_empty() && !self.has_committed_branch(&sid) {
            self.book.drop_session(&sid);
        }
        if let Some(pool) = &self.mcp_pool {
            for call in parked {
                pool.answer_call(
                    &call,
                    "turn superseded by rewound request",
                    true,
                    Vec::new(),
                );
            }
        }
        if !sid.is_empty()
            && let Some(driver) = self.driver_for_session(&sid)
        {
            driver.cancel(&sid);
        }
        self.logger.record(json!({
            "rid": rid,
            "model": model_id,
            "how": "tool_supersede",
            "status": 0,
            "session": sid,
            "round": round,
        }));
    }

    fn abort_active_turn(&self, turn: &Arc<ActiveTurn>) {
        let (sid, pending, sink_opt) = {
            let mut inner = turn.inner.lock().expect("turn mutex");
            if inner.suspended.is_some() || inner.finished {
                return;
            }
            inner.aborted = true;
            turn.aborted_flag.store(true, Ordering::Release);
            if let Some(t) = inner.window_timer.take() {
                t.abort();
            }
            (
                inner.session_id.clone(),
                std::mem::take(&mut inner.pending),
                inner.sink.take(),
            )
        };
        if let Some(s_arc) = sink_opt
            && let Ok(mut s) = s_arc.lock()
        {
            s.mark_aborted();
        }
        if let Some(pool) = &self.mcp_pool {
            for call in pending {
                pool.answer_call(&call, "turn was cancelled", true, Vec::new());
            }
        }
        if !sid.is_empty()
            && let Some(driver) = self.driver_for_session(&sid)
        {
            driver.cancel(&sid);
        }
    }

    fn spawn_leg_abort_watcher(
        self: &Arc<Self>,
        turn: Arc<ActiveTurn>,
        client_abort: Arc<ClientAbort>,
        leg_round: usize,
    ) {
        let engine = self.clone();
        tokio::spawn(async move {
            let abort_fut = client_abort.notify.notified();
            let done_fut = turn.leg_done_notify.notified();
            tokio::pin!(abort_fut);
            tokio::pin!(done_fut);
            abort_fut.as_mut().enable();
            done_fut.as_mut().enable();

            let still_same_leg = |act: &ActiveTurn| {
                let inner = act.inner.lock().expect("turn mutex");
                !inner.finished && inner.suspended.is_none() && inner.rounds == leg_round
            };

            if client_abort.is_aborted() {
                if still_same_leg(&turn) {
                    engine.abort_active_turn(&turn);
                }
                return;
            }
            if !still_same_leg(&turn) {
                return;
            }

            tokio::select! {
                _ = abort_fut => {
                    if still_same_leg(&turn) {
                        engine.abort_active_turn(&turn);
                    }
                }
                _ = done_fut => {}
            }
        });
    }

    fn cancel_interrupted_turn(&self, turn: &Arc<ActiveTurn>) {
        let (sid, pending) = {
            let mut inner = turn.inner.lock().expect("turn mutex");
            let Some(intr) = inner.interrupt.as_mut() else {
                return;
            };
            if intr.cancelled {
                return;
            }
            intr.cancelled = true;
            if let Some(timer) = intr.timer.take() {
                timer.abort();
            }
            if let Some(wt) = inner.window_timer.take() {
                wt.abort();
            }
            (inner.session_id.clone(), std::mem::take(&mut inner.pending))
        };
        if let Some(pool) = &self.mcp_pool {
            for call in pending {
                pool.answer_call(
                    &call,
                    "turn interrupted by a new user message",
                    true,
                    Vec::new(),
                );
            }
        }
        if !sid.is_empty()
            && let Some(driver) = self.driver_for_session(&sid)
        {
            driver.cancel(&sid);
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_stateful_session(
        self: &Arc<Self>,
        backend: &Arc<BackendSlot>,
        body: &Value,
        target_plane: Option<&ExecutionPlaneSpec>,
        cp_snap: &molten_mcp::tools::ControlPlaneSnapshot,
        model_id: &str,
        resume_sid: Option<&str>,
        aborted_flag: &AtomicBool,
        rid: &str,
    ) -> Result<String, DriverError> {
        let driver = &backend.driver;
        let mcp_pool = self
            .mcp_pool
            .as_ref()
            .ok_or_else(|| DriverError::Rpc("no mcp pool".to_string()))?;
        let ready_wait_ms = backend.mcp_ready_wait_ms;
        let max_attempts = if resume_sid.is_some() {
            1
        } else {
            1 + if ready_wait_ms > 0 {
                backend.mcp_ready_retries
            } else {
                0
            }
        };
        let raw_tools = mcp_tools_for(body);
        let per_session = driver.uses_per_session_mcp_pool();

        for attempt in 1..=max_attempts {
            if aborted_flag.load(Ordering::Acquire) {
                return Err(DriverError::ClientGone);
            }
            let handle: PoolHandle = match target_plane {
                Some(plane) => {
                    mcp_pool.acquire_plane_pool(&backend.id, per_session, plane, &raw_tools)
                }
                None => mcp_pool.acquire_mcp_pool_for_backend(
                    &backend.id,
                    per_session,
                    "harness",
                    &raw_tools,
                ),
            };
            if aborted_flag.load(Ordering::Acquire) {
                mcp_pool.release_pending_attach(&handle.token);
                return Err(DriverError::ClientGone);
            }
            let mut mcp_vals: Vec<Value> = Vec::new();
            for spec in mcp_pool.mcp_servers_for(&handle, resume_sid) {
                if let Ok(value) = serde_json::to_value(spec) {
                    mcp_vals.push(value);
                }
            }
            let open_res = if let Some(rsid) = resume_sid {
                driver
                    .load_session(
                        rsid,
                        SessionOpenOptions {
                            mcp_servers: mcp_vals,
                            ..Default::default()
                        },
                    )
                    .await
            } else {
                driver
                    .new_session(SessionOpenOptions {
                        mcp_servers: mcp_vals,
                        ..Default::default()
                    })
                    .await
            };
            let opened = match open_res {
                Ok(s) => s,
                Err(e) => {
                    mcp_pool.release_pending_attach(&handle.token);
                    return Err(e);
                }
            };

            let sid = opened.session_id;
            self.record_session_backend(&sid, &backend.id);
            mcp_pool.set_session_target_plane(&sid, target_plane.cloned());
            mcp_pool.attach_session_mcp(
                &sid,
                &handle.token,
                &raw_tools,
                Some(cp_snap.clone()),
                None,
            );
            mcp_pool.release_pending_attach(&handle.token);
            mcp_pool.mark_session_live(&sid);
            if let Ok(mut b) = self.busy_sessions.lock() {
                b.insert(sid.clone());
            }
            mcp_pool.touch_session_activity(&sid);
            if backend.get_models().is_empty() && !opened.models.is_empty() {
                backend.set_models(opened.models);
            }

            if aborted_flag.load(Ordering::Acquire) {
                if let Ok(mut b) = self.busy_sessions.lock() {
                    b.remove(&sid);
                }
                if resume_sid.is_some() {
                    mcp_pool.release_live_session(&sid, "client_gone");
                } else {
                    self.discard_session(sid);
                }
                return Err(DriverError::ClientGone);
            }

            if ready_wait_ms > 0 && mcp_pool.get_pool_held_fp(&handle.token).is_none() {
                let (ready, aborted, waited_ms) = mcp_pool
                    .wait_for_mcp_ready(&handle.token, ready_wait_ms, aborted_flag)
                    .await;
                if aborted || aborted_flag.load(Ordering::Acquire) {
                    if let Ok(mut b) = self.busy_sessions.lock() {
                        b.remove(&sid);
                    }
                    if resume_sid.is_some() {
                        mcp_pool.release_live_session(&sid, "client_gone");
                    } else {
                        self.discard_session(sid);
                    }
                    return Err(DriverError::ClientGone);
                }
                if !ready || mcp_pool.get_pool_held_fp(&handle.token).is_none() {
                    if let Ok(mut b) = self.busy_sessions.lock() {
                        b.remove(&sid);
                    }
                    if resume_sid.is_some() {
                        mcp_pool.release_live_session(&sid, "mcp_not_ready");
                        return Err(DriverError::McpNotReady(
                            "local_mcp tools/list timed out on resume".to_string(),
                        ));
                    }
                    self.discard_session(sid.clone());
                    if attempt < max_attempts {
                        self.logger.record(json!({
                            "rid": rid,
                            "model": model_id,
                            "backend": backend.id,
                            "how": "mcp_preload_retry",
                            "status": 0,
                            "session": sid,
                            "attempt": attempt,
                            "max_retries": backend.mcp_ready_retries,
                            "wait_ms": ready_wait_ms,
                        }));
                        continue;
                    }
                    return Err(DriverError::McpNotReady(
                        "local_mcp tools/list did not become ready".to_string(),
                    ));
                }
                if waited_ms > 0 {
                    self.logger.record(json!({
                        "rid": rid,
                        "model": model_id,
                        "backend": backend.id,
                        "how": "mcp_ready_delayed",
                        "status": 0,
                        "session": sid,
                        "ms": waited_ms,
                        "resume": resume_sid.is_some(),
                    }));
                }
            }

            if let Err(e) = driver.set_model(&sid, model_id).await {
                if let Ok(mut b) = self.busy_sessions.lock() {
                    b.remove(&sid);
                }
                if resume_sid.is_some() {
                    mcp_pool.release_live_session(&sid, "set_model_failed");
                } else {
                    self.discard_session(sid);
                }
                return Err(e);
            }

            mcp_pool.evict_idle_mcp_sessions();
            return Ok(sid);
        }

        Err(DriverError::McpNotReady(
            "local_mcp tools/list did not become ready".to_string(),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_ephemeral(
        self: &Arc<Self>,
        backend: Arc<BackendSlot>,
        protocol: DownstreamProtocol,
        method: &str,
        url_path: &str,
        headers: &BTreeMap<String, String>,
        body: Value,
        rid: String,
        t0: i64,
        primary_model: ResolvedModel,
        kind: &str,
        client_aborted: Arc<AtomicBool>,
    ) -> HttpOutcome {
        let driver = backend.driver.clone();
        let mcp_pool = self.mcp_pool.as_ref().unwrap().clone();
        let models = backend.get_models();
        let eph_model = resolve_ephemeral_model(&models, &primary_model, kind, &self.cfg.acp);
        let stream = body.get("stream").and_then(Value::as_bool) == Some(true);
        let created = now_ms() / 1000;
        let requested = body
            .get("model")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&eph_model.id)
            .to_string();
        let budgets = MediaBudgets {
            max_latest_images: self.cfg.max_latest_images,
            max_image_bytes: self.cfg.max_image_bytes,
            max_turn_media_bytes: self.cfg.max_turn_media_bytes,
        };
        let is_compaction = kind == "compaction";

        let mut turn = build_turn(
            &body,
            &TurnBuildOptions {
                first: true,
                start: 0,
                include_assistant: true,
                control_plane: String::new(),
                context_block_available: is_compaction,
                use_compaction_budget: is_compaction,
                ..Default::default()
            },
            &budgets,
        )
        .await;

        if turn.blocks.is_empty() {
            return HttpOutcome::Json {
                status: StatusCode::BAD_REQUEST,
                headers: Vec::new(),
                body: format_error_body(
                    protocol,
                    400,
                    "invalid_request_error",
                    "no new message for the sub-agent",
                ),
            };
        }

        let (sink, rx) = TurnSink::new(protocol, stream, rid.clone(), created, requested);
        let this = self.clone();
        let kind_owned = kind.to_string();
        let trace_inbound = this.trace_recorder.enabled().then(|| {
            json!({
                "method": method,
                "url": url_path,
                "headers": headers,
                "body": body.clone(),
            })
        });

        tokio::spawn(async move {
            let window_tokens = estimate_window_tokens(&body);
            let build_base =
                |t: &molten_core::history::BuiltTurn, fallback: bool| -> Map<String, Value> {
                    let mut m = Map::new();
                    m.insert("rid".into(), json!(rid));
                    m.insert("model".into(), json!(eph_model.id));
                    if eph_model.id != primary_model.id {
                        m.insert("requested_model".into(), json!(primary_model.id));
                    }
                    m.insert("how".into(), json!("ephemeral"));
                    m.insert("why".into(), json!(kind_owned));
                    m.insert("sent".into(), json!(t.stats.sent));
                    m.insert("bytes".into(), json!(t.stats.bytes));
                    m.insert("prompt_bytes".into(), json!(t.stats.bytes));
                    m.insert("dropped_blocks".into(), json!(t.stats.dropped_blocks));
                    if t.stats.prompt_oversize {
                        m.insert("prompt_oversize".into(), json!(true));
                    }
                    if fallback {
                        m.insert("compaction_mcp_fallback".into(), json!(true));
                    }
                    m
                };
            let mut base = build_base(&turn, false);
            let use_compaction_mcp = is_compaction
                && (!turn.stats.dropped_blocks.is_empty()
                    || turn
                        .extracted_blocks
                        .iter()
                        .any(|b| b.kind == "task-notice"));

            if !this.reserve_start().await {
                base.insert("status".into(), json!(429));
                base.insert("ms".into(), json!(now_ms() - t0));
                base.insert("err".into(), json!("queue timeout"));
                this.logger.record(Value::Object(base));
                if let Ok(mut s) = sink.lock() {
                    s.finish_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "rate_limit_error",
                        "queue timeout; retry shortly",
                        vec![("retry-after".into(), "5".into())],
                    );
                }
                return;
            }

            if client_aborted.load(Ordering::Acquire) {
                base.insert("status".into(), json!(499));
                base.insert("ms".into(), json!(now_ms() - t0));
                base.insert("err".into(), json!("client_gone"));
                this.logger.record(Value::Object(base));
                return;
            }

            let open_inline = async {
                let s = driver.new_session(SessionOpenOptions::default()).await?;
                let sid = s.session_id;
                this.record_session_backend(&sid, &backend.id);
                if let Ok(mut b) = this.busy_sessions.lock() {
                    b.insert(sid.clone());
                }
                mcp_pool.touch_session_activity(&sid);
                mcp_pool.mark_session_live(&sid);
                if backend.get_models().is_empty() && !s.models.is_empty() {
                    backend.set_models(s.models);
                }
                if let Err(e) = driver.set_model(&sid, &eph_model.id).await {
                    if let Ok(mut b) = this.busy_sessions.lock() {
                        b.remove(&sid);
                    }
                    this.discard_session(sid);
                    return Err(e);
                }
                Ok::<String, DriverError>(sid)
            };

            let sid_res: Result<String, DriverError> = if use_compaction_mcp {
                let comp_tools = vec![context_block_tool()];
                let pool = mcp_pool.acquire_mcp_pool_for_backend(
                    &backend.id,
                    driver.uses_per_session_mcp_pool(),
                    "compaction",
                    &comp_tools,
                );
                let mcp_specs = mcp_pool.mcp_servers_for(&pool, None);
                let mcp_vals: Vec<Value> = mcp_specs
                    .into_iter()
                    .filter_map(|s| serde_json::to_value(s).ok())
                    .collect();
                match driver
                    .new_session(SessionOpenOptions {
                        mcp_servers: mcp_vals,
                        ..Default::default()
                    })
                    .await
                {
                    Ok(s) => {
                        let sid = s.session_id;
                        this.record_session_backend(&sid, &backend.id);
                        if let Ok(mut b) = this.busy_sessions.lock() {
                            b.insert(sid.clone());
                        }
                        mcp_pool.touch_session_activity(&sid);
                        mcp_pool.mark_session_live(&sid);
                        mcp_pool.attach_session_mcp(
                            &sid,
                            &pool.token,
                            &comp_tools,
                            None,
                            Some(this.cfg.acp.compaction_max_block_reads),
                        );
                        mcp_pool.release_pending_attach(&pool.token);

                        let ready_wait_ms = backend.mcp_ready_wait_ms;
                        let mut preload_timed_out = false;
                        if ready_wait_ms > 0 && mcp_pool.get_pool_held_fp(&pool.token).is_none() {
                            let (ready, _, _) = mcp_pool
                                .wait_for_mcp_ready(&pool.token, ready_wait_ms, &client_aborted)
                                .await;
                            if !ready || mcp_pool.get_pool_held_fp(&pool.token).is_none() {
                                preload_timed_out = true;
                            }
                        }

                        if preload_timed_out {
                            if let Ok(mut b) = this.busy_sessions.lock() {
                                b.remove(&sid);
                            }
                            this.discard_session(sid.clone());
                            this.logger.record(json!({
                                "rid": rid,
                                "model": eph_model.id,
                                "how": "compaction_mcp_fallback",
                                "status": 0,
                                "session": sid,
                                "wait_ms": ready_wait_ms,
                                "compaction_mcp_fallback": true,
                            }));
                            turn = build_turn(
                                &body,
                                &TurnBuildOptions {
                                    first: true,
                                    start: 0,
                                    include_assistant: true,
                                    control_plane: String::new(),
                                    context_block_available: false,
                                    use_compaction_budget: true,
                                    ..Default::default()
                                },
                                &budgets,
                            )
                            .await;
                            base = build_base(&turn, true);
                            open_inline.await
                        } else {
                            let _ = this.context_store.persist_context_blocks(
                                &sid,
                                &turn.extracted_blocks,
                                &rid,
                            );
                            match driver.set_model(&sid, &eph_model.id).await {
                                Ok(()) => Ok(sid),
                                Err(e) => {
                                    if let Ok(mut b) = this.busy_sessions.lock() {
                                        b.remove(&sid);
                                    }
                                    this.discard_session(sid);
                                    Err(e)
                                }
                            }
                        }
                    }
                    Err(e) => {
                        mcp_pool.release_pending_attach(&pool.token);
                        Err(e)
                    }
                }
            } else {
                open_inline.await
            };

            let sid = match sid_res {
                Ok(s) => s,
                Err(e) => {
                    this.handle_driver_failure(&backend, &sink, &e, base, t0);
                    return;
                }
            };

            if let Some(inbound_val) = &trace_inbound {
                let _ = this.trace_recorder.record(
                    &rid,
                    inbound_val,
                    &json!({
                        "how": "ephemeral",
                        "why": kind_owned,
                        "ephemeralKind": kind_owned,
                        "capabilities": driver.capabilities(),
                        "droppedBlocks": turn.stats.dropped_blocks,
                    }),
                    &json!({
                        "sessionId": sid,
                        "model": eph_model.id,
                        "promptBlocks": turn.blocks,
                        "mcpPoolKind": mcp_pool.get_pool_kind(&sid),
                        "mcpTools": mcp_pool.get_session_tools(&sid).iter().filter_map(|t| t.get("name")).collect::<Vec<_>>(),
                    }),
                );
            }

            let acc = Arc::new(Mutex::new((String::new(), String::new(), String::new())));
            let acc_cb = acc.clone();
            let sink_cb = sink.clone();
            let aborted_cb = client_aborted.clone();
            spawn_sse_keepalive(
                &sink,
                SSE_KEEPALIVE_INTERVAL,
                SSE_FIRST_PAYLOAD_KEEPALIVE_DELAY,
                Some(KeepaliveAbort::Flag(client_aborted.clone())),
            );
            let prompt_res = driver
                .prompt(
                    &sid,
                    turn.blocks,
                    0,
                    Box::new(move |u| {
                        if aborted_cb.load(Ordering::Acquire) {
                            return;
                        }
                        let Some(d) = delta_of(&u) else { return };
                        if let Ok(mut a) = acc_cb.lock() {
                            if let Some(r) = &d.reasoning {
                                a.2.push_str(r);
                                if let Ok(mut s) = sink_cb.lock() {
                                    s.send_reasoning(r);
                                }
                            }
                            if let Some(c) = &d.content {
                                a.0.push_str(c);
                                a.1.push_str(c);
                                if let Ok(mut s) = sink_cb.lock() {
                                    s.send_text(c);
                                }
                            }
                        }
                    }),
                )
                .await;

            if let Ok(mut b) = this.busy_sessions.lock() {
                b.remove(&sid);
            }
            this.discard_session(sid);
            mcp_pool.evict_idle_mcp_sessions();

            match prompt_res {
                Ok(result) => {
                    let (mut text, streamed, thought) =
                        acc.lock().map(|g| g.clone()).unwrap_or_default();
                    if text.is_empty() && !result.response.is_empty() {
                        text = result.response;
                    }
                    if client_aborted.load(Ordering::Acquire) {
                        base.insert("status".into(), json!(499));
                        base.insert("ms".into(), json!(now_ms() - t0));
                        base.insert("err".into(), json!("client_gone"));
                        this.logger.record(Value::Object(base));
                        return;
                    }
                    if text.trim().is_empty() {
                        base.insert("status".into(), json!(502));
                        base.insert("ms".into(), json!(now_ms() - t0));
                        base.insert("err".into(), json!("empty"));
                        this.logger.record(Value::Object(base));
                        if let Ok(mut s) = sink.lock() {
                            s.finish_error(
                                StatusCode::BAD_GATEWAY,
                                "api_error",
                                "upstream harness returned no answer",
                                Vec::new(),
                            );
                        }
                        return;
                    }
                    let raw_acp_usage = result.usage.as_ref().map(acp_usage_value);
                    let usage = window_usage(
                        window_tokens,
                        result.usage.as_ref(),
                        Some(&text),
                        (!thought.is_empty()).then_some(thought.as_str()),
                        None,
                    );
                    backend.record_success();
                    base.insert("backend".into(), json!(backend.id));
                    base.insert("status".into(), json!(200));
                    base.insert("ms".into(), json!(now_ms() - t0));
                    base.insert("stream".into(), json!(stream));
                    base.insert("usage".into(), usage.clone());
                    if let Some(au) = raw_acp_usage {
                        base.insert("acp_usage".into(), au);
                    }
                    this.logger.record(Value::Object(base));
                    let rest = if text.len() > streamed.len() {
                        &text[streamed.len()..]
                    } else {
                        ""
                    };
                    if let Ok(mut s) = sink.lock() {
                        s.finish_reply(
                            &text,
                            rest,
                            (!thought.is_empty()).then_some(thought.as_str()),
                            &usage,
                        );
                    }
                }
                Err(e) => {
                    this.handle_driver_failure(&backend, &sink, &e, base, t0);
                }
            }
        });

        rx.await.unwrap_or_else(|_| HttpOutcome::Json {
            status: StatusCode::BAD_GATEWAY,
            headers: Vec::new(),
            body: format_error_body(protocol, 502, "api_error", "turn dropped"),
        })
    }

    fn handle_driver_failure(
        &self,
        backend: &BackendSlot,
        sink: &Arc<Mutex<TurnSink>>,
        err: &DriverError,
        mut base: Map<String, Value>,
        t0: i64,
    ) {
        let ms = now_ms() - t0;
        base.insert("backend".into(), json!(backend.id));
        base.insert("ms".into(), json!(ms));
        match err {
            DriverError::ClientGone => {
                base.insert("status".into(), json!(499));
                base.insert("err".into(), json!("client_gone"));
                self.logger.record(Value::Object(base));
            }
            DriverError::McpNotReady(msg) => {
                base.insert("status".into(), json!(503));
                base.insert("err".into(), json!(msg));
                self.logger.record(Value::Object(base));
                if let Ok(mut s) = sink.lock() {
                    s.finish_error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "api_error",
                        &format!("local_mcp not ready; retry shortly: {msg}"),
                        vec![("retry-after".into(), "2".into())],
                    );
                }
            }
            DriverError::Timeout(msg) => {
                backend.record_failure(&self.dir);
                base.insert("status".into(), json!(504));
                base.insert("err".into(), json!(msg));
                self.logger.record(Value::Object(base));
                if let Ok(mut s) = sink.lock() {
                    s.finish_error(
                        StatusCode::GATEWAY_TIMEOUT,
                        "api_error",
                        "upstream harness timed out",
                        Vec::new(),
                    );
                }
            }
            _ => {
                let msg = err.to_string();
                if err.is_rate_limit() {
                    backend.cool_down(&self.dir, 60_000, "rate_limited");
                    base.insert("status".into(), json!(429));
                    base.insert("err".into(), json!(msg));
                    self.logger.record(Value::Object(base));
                    if let Ok(mut s) = sink.lock() {
                        s.finish_error(
                            StatusCode::TOO_MANY_REQUESTS,
                            "rate_limit_error",
                            &format!("upstream quota/rate limit: {msg}"),
                            vec![("retry-after".into(), "60".into())],
                        );
                    }
                    return;
                }
                if err.is_account_forbidden() {
                    backend.cool_down(&self.dir, 600_000, "forbidden");
                    base.insert("status".into(), json!(424));
                    base.insert("err".into(), json!(msg));
                    self.logger.record(Value::Object(base));
                    if let Ok(mut s) = sink.lock() {
                        s.finish_error(
                            StatusCode::FAILED_DEPENDENCY,
                            "invalid_request_error",
                            &format!("upstream refused the account: {msg}; stopped, not retried"),
                            Vec::new(),
                        );
                    }
                    return;
                }
                if err.is_auth_error() {
                    backend.cool_down(&self.dir, 60_000, "unauthorized");
                    base.insert("status".into(), json!(424));
                    base.insert("err".into(), json!(msg));
                    self.logger.record(Value::Object(base));
                    if let Ok(mut s) = sink.lock() {
                        s.finish_error(
                            StatusCode::FAILED_DEPENDENCY,
                            "invalid_request_error",
                            &format!("upstream backend credential missing: {msg}"),
                            Vec::new(),
                        );
                    }
                    return;
                }
                if err.is_slot_fault() {
                    backend.record_failure(&self.dir);
                }
                base.insert("status".into(), json!(502));
                base.insert("err".into(), json!(msg));
                self.logger.record(Value::Object(base));
                if let Ok(mut s) = sink.lock() {
                    s.finish_error(
                        StatusCode::BAD_GATEWAY,
                        "api_error",
                        &format!("upstream harness failed: {msg}"),
                        Vec::new(),
                    );
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn handle_inference_request(
        self: &Arc<Self>,
        protocol: DownstreamProtocol,
        method: &str,
        url_path: &str,
        headers: BTreeMap<String, String>,
        body: Value,
        rid: String,
        client_abort: Arc<ClientAbort>,
    ) -> HttpOutcome {
        self.handle_inference_request_with_headers(
            protocol,
            method,
            url_path,
            headers,
            body,
            rid,
            client_abort,
        )
        .await
        .0
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn handle_inference_request_with_headers(
        self: &Arc<Self>,
        protocol: DownstreamProtocol,
        method: &str,
        url_path: &str,
        headers: BTreeMap<String, String>,
        mut body: Value,
        rid: String,
        client_abort: Arc<ClientAbort>,
    ) -> (HttpOutcome, Vec<(String, String)>) {
        let t0 = now_ms();
        if body.get("n").and_then(Value::as_u64).is_some_and(|n| n > 1) {
            return (
                HttpOutcome::Json {
                    status: StatusCode::BAD_REQUEST,
                    headers: Vec::new(),
                    body: format_error_body(
                        protocol,
                        400,
                        "invalid_request_error",
                        "n>1 is not supported",
                    ),
                },
                Vec::new(),
            );
        }

        let mut explicit_session_id: Option<String> = header_value(&headers, MOLTEN_SESSION_HEADER)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        if let Some(sid) = explicit_session_id.as_deref()
            && !is_valid_attach_session_id(sid)
        {
            return (
                HttpOutcome::Json {
                    status: StatusCode::BAD_REQUEST,
                    headers: Vec::new(),
                    body: format_error_body(
                        protocol,
                        400,
                        "invalid_request_error",
                        &format!("invalid session id: {sid}"),
                    ),
                },
                Vec::new(),
            );
        }

        if self.backends.is_empty() {
            if let Some((rem_ms, reason)) = self.is_cooling_down() {
                let wait_secs = ((rem_ms + 999) / 1000).max(1);
                self.logger.record(json!({
                    "rid": rid,
                    "model": body.get("model"),
                    "status": 429,
                    "ms": now_ms() - t0,
                    "err": format!("cooldown:{reason}"),
                }));
                return (
                    HttpOutcome::Json {
                        status: StatusCode::TOO_MANY_REQUESTS,
                        headers: vec![("retry-after".into(), wait_secs.to_string())],
                        body: format_error_body(
                            protocol,
                            429,
                            "rate_limit_error",
                            &format!("cooling down ({reason})"),
                        ),
                    },
                    Vec::new(),
                );
            }
            return (
                self.handle_gemini_api_request(protocol, body, rid, t0, client_abort.flag.clone())
                    .await,
                Vec::new(),
            );
        }

        let mut messages = body
            .get("messages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let pre_blocks = extract_context_blocks(&messages);
        if !pre_blocks.is_empty() {
            self.task_ledger.ingest_blocks(&pre_blocks, None);
        }

        let requested = body
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let explicit_effort = body
            .get("reasoning_effort")
            .and_then(Value::as_str)
            .or_else(|| {
                body.get("reasoning")
                    .and_then(|r| r.get("effort"))
                    .and_then(Value::as_str)
            })
            .map(ToOwned::to_owned);

        let mut requested_model = requested.clone();
        let mut inline_model_plane: Option<String> = None;
        let mut resolved = self.resolve_backend_model(&requested_model, explicit_effort.as_deref());
        if resolved.is_none()
            && let Some((base_model, inline_plane)) = split_model_plane_selector(&requested)
        {
            requested_model = base_model.to_string();
            inline_model_plane = Some(inline_plane.to_string());
            resolved = self.resolve_backend_model(&requested_model, explicit_effort.as_deref());
        }
        if resolved.is_none() && !requested_model.is_empty() {
            let last_miss = self.last_miss_refresh_ms.load(Ordering::Relaxed) as i64;
            if now_ms() - last_miss >= MODEL_MISS_REFRESH_COOLDOWN_MS {
                self.last_miss_refresh_ms
                    .store(now_ms() as u64, Ordering::Relaxed);
                let _ = self.refresh_models().await;
                resolved = self.resolve_backend_model(&requested_model, explicit_effort.as_deref());
            }
        }
        let Some((mut backend_slot, mut m)) = resolved else {
            if self.gemini_api.is_some() {
                return (
                    self.handle_gemini_api_request(
                        protocol,
                        body,
                        rid,
                        t0,
                        client_abort.flag.clone(),
                    )
                    .await,
                    Vec::new(),
                );
            }
            return (
                HttpOutcome::Json {
                    status: StatusCode::BAD_REQUEST,
                    headers: Vec::new(),
                    body: format_error_body(
                        protocol,
                        400,
                        "invalid_request_error",
                        &format!("unknown model {requested}"),
                    ),
                },
                Vec::new(),
            );
        };

        if backend_slot.is_cooling_down().is_some() {
            if let Some((alt_slot, alt_m)) = self
                .resolve_failover_candidates(
                    &backend_slot,
                    &requested_model,
                    explicit_effort.as_deref(),
                )
                .into_iter()
                .next()
            {
                backend_slot = alt_slot;
                m = alt_m;
            } else if let Some((rem_ms, reason)) = backend_slot.is_cooling_down() {
                let wait_secs = ((rem_ms + 999) / 1000).max(1);
                self.logger.record(json!({
                    "rid": rid,
                    "backend": backend_slot.id,
                    "model": body.get("model"),
                    "status": 429,
                    "ms": now_ms() - t0,
                    "err": format!("cooldown:{reason}"),
                }));
                return (
                    HttpOutcome::Json {
                        status: StatusCode::TOO_MANY_REQUESTS,
                        headers: vec![("retry-after".into(), wait_secs.to_string())],
                        body: format_error_body(
                            protocol,
                            429,
                            "rate_limit_error",
                            &format!("backend {} cooling down ({reason})", backend_slot.id),
                        ),
                    },
                    Vec::new(),
                );
            }
        }

        let header_plane: Option<ResolvedPlaneTarget> = match self.resolve_header_plane(&headers) {
            Some(Ok(resolved)) => Some(resolved),
            Some(Err(err)) => {
                let (status, code) = plane_error_parts(&err);
                self.logger.record(json!({
                    "rid": rid,
                    "backend": backend_slot.id,
                    "model": m.id,
                    "status": status.as_u16(),
                    "ms": now_ms() - t0,
                    "err": format!("plane_rejected:{err}"),
                }));
                return (
                    HttpOutcome::Json {
                        status,
                        headers: Vec::new(),
                        body: format_error_body(protocol, status.as_u16(), code, &err.to_string()),
                    },
                    Vec::new(),
                );
            }
            None => None,
        };

        let mut inline_model_plane_selected = false;
        let model_plane_target: Option<ResolvedPlaneTarget> = if header_plane.is_none() {
            match inline_model_plane.as_deref() {
                Some(plane_id) => match self.resolve_inline_model_plane(plane_id) {
                    Ok(resolved) => {
                        inline_model_plane_selected = true;
                        Some(resolved)
                    }
                    Err(err) => {
                        let (status, code) = plane_error_parts(&err);
                        self.logger.record(json!({
                            "rid": rid,
                            "backend": backend_slot.id,
                            "model": m.id,
                            "status": status.as_u16(),
                            "ms": now_ms() - t0,
                            "err": format!("plane_rejected:{err}"),
                        }));
                        return (
                            HttpOutcome::Json {
                                status,
                                headers: Vec::new(),
                                body: format_error_body(
                                    protocol,
                                    status.as_u16(),
                                    code,
                                    &err.to_string(),
                                ),
                            },
                            Vec::new(),
                        );
                    }
                },
                None => None,
            }
        } else {
            None
        };
        let header_plane: Option<ResolvedPlaneTarget> = header_plane.or(model_plane_target);

        if let Some(eph_kind) = ephemeral_kind(&body, &headers) {
            return (
                self.handle_ephemeral(
                    backend_slot,
                    protocol,
                    method,
                    url_path,
                    &headers,
                    body,
                    rid,
                    t0,
                    m,
                    eph_kind,
                    client_abort.flag.clone(),
                )
                .await,
                Vec::new(),
            );
        }

        let activate_header = header_value(&headers, MOLTEN_ACTIVATE_HEADER).is_some_and(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        });
        let mut activate_requested = activate_header;
        if let Some(idx) = messages
            .iter()
            .rposition(|msg| msg.get("role").and_then(Value::as_str) == Some("user"))
        {
            let mut updated = messages[idx].clone();
            if strip_inline_activate_message(&mut updated).is_some() {
                activate_requested = true;
                if let Some(arr) = body.get_mut("messages").and_then(Value::as_array_mut)
                    && let Some(slot) = arr.get_mut(idx)
                {
                    *slot = updated.clone();
                }
                messages[idx] = updated;
            }
        }

        let client_sess = client_session_of(&headers, &body);
        let client_session_fp = if client_sess.is_empty() {
            String::new()
        } else {
            text_fp(&client_sess)
        };
        let opening = opening_of(&messages);
        if activate_requested {
            let had_explicit_session = explicit_session_id.is_some();
            let scope = conversation_scope(&opening, &client_session_fp);
            let target_sel: String = if let Some(sel) = explicit_session_id.clone() {
                sel
            } else if let Some(active_sid) = self
                .turns_by_scope
                .lock()
                .ok()
                .and_then(|by_scope| by_scope.get(&scope).cloned())
                .and_then(|turn| turn.inner.lock().ok().map(|inner| inner.session_id.clone()))
                .filter(|sid| !sid.trim().is_empty())
            {
                active_sid
            } else {
                "latest".to_string()
            };
            if let Ok(outcome) = self.activate_session(&target_sel)
                && !had_explicit_session
                && body_messages(&messages).len() <= 1
            {
                explicit_session_id = Some(outcome.session_id);
            }
        }
        let gate_key = match &explicit_session_id {
            Some(sel) => {
                let resolved_sid = self
                    .book
                    .resolve_session_selector(sel)
                    .ok()
                    .map(|b| b.session_id);
                format!("attach:{}", resolved_sid.as_deref().unwrap_or(sel))
            }
            None => conversation_scope(&opening, &client_session_fp),
        };

        let (gate_token, _) = match self.acquire_gate(&gate_key, &client_abort.flag).await {
            Ok(g) => g,
            Err("client_gone") => {
                self.logger.record(json!({
                    "rid": rid,
                    "backend": backend_slot.id,
                    "model": m.id,
                    "status": 499,
                    "ms": now_ms() - t0,
                    "err": "client_gone",
                }));
                return (
                    HttpOutcome::Json {
                        status: StatusCode::BAD_REQUEST,
                        headers: Vec::new(),
                        body: format_error_body(
                            protocol,
                            499,
                            "invalid_request_error",
                            "client gone",
                        ),
                    },
                    Vec::new(),
                );
            }
            Err(_) => {
                self.logger.record(json!({
                    "rid": rid,
                    "backend": backend_slot.id,
                    "model": m.id,
                    "status": 429,
                    "ms": now_ms() - t0,
                    "err": "busy",
                }));
                return (
                    HttpOutcome::Json {
                        status: StatusCode::TOO_MANY_REQUESTS,
                        headers: vec![("retry-after".into(), "2".into())],
                        body: format_error_body(
                            protocol,
                            429,
                            "rate_limit_error",
                            "another request in the same session is still in flight; retry shortly",
                        ),
                    },
                    Vec::new(),
                );
            }
        };

        self.handle_stateful_turn(
            backend_slot,
            protocol,
            method,
            url_path,
            headers,
            body,
            messages,
            rid,
            t0,
            m,
            opening,
            gate_key,
            gate_token,
            client_session_fp,
            header_plane,
            inline_model_plane_selected,
            client_abort,
            explicit_session_id,
            requested_model,
            explicit_effort,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_stateful_turn(
        self: &Arc<Self>,
        backend_slot: Arc<BackendSlot>,
        protocol: DownstreamProtocol,
        method: &str,
        url_path: &str,
        headers: BTreeMap<String, String>,
        body: Value,
        messages: Vec<Value>,
        rid: String,
        t0: i64,
        m: ResolvedModel,
        opening: String,
        gate_key: String,
        gate_token: u64,
        client_session_fp: String,
        header_plane: Option<ResolvedPlaneTarget>,
        inline_model_plane_selected: bool,
        client_abort: Arc<ClientAbort>,
        explicit_session_id: Option<String>,
        requested_model: String,
        explicit_effort: Option<String>,
    ) -> (HttpOutcome, Vec<(String, String)>) {
        let driver = backend_slot.driver.clone();
        let mcp_pool = self.mcp_pool.as_ref().unwrap().clone();
        let mcp_only = backend_slot.mcp_only;
        let stream = body.get("stream").and_then(Value::as_bool) == Some(true);
        let created = now_ms() / 1000;
        let shown = body
            .get("model")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&m.id)
            .to_string();

        let dialogue_count = body_messages(&messages).len();
        let fps = fingerprints(&messages);
        let chain = chain_of(&fps);
        let legacy_chain = legacy_chain_of(&messages);
        let scope = conversation_scope(&opening, &client_session_fp);
        let opening_summary = opening_summary_of(&messages);
        let explicit_sid: Option<String> = explicit_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        enum AttachBranchErr {
            Invalid(String),
            Ambiguous {
                prefix: String,
                candidates: Vec<String>,
            },
            Busy(Box<BranchRecord>),
            NotFound(String),
        }

        let resolve_branch =
            |ignore_attach_busy: bool| -> Result<Option<BranchRecord>, AttachBranchErr> {
                if let Some(sid) = explicit_sid.as_deref() {
                    match self.book.resolve_session_selector(sid) {
                        Ok(found) => {
                            let is_busy = !ignore_attach_busy
                                && self
                                    .busy_sessions
                                    .lock()
                                    .map(|b| b.contains(&found.session_id))
                                    .unwrap_or(false);
                            if is_busy {
                                Err(AttachBranchErr::Busy(Box::new(found)))
                            } else {
                                Ok(Some(found))
                            }
                        }
                        Err(SessionSelectorError::InvalidSelector(v)) => {
                            Err(AttachBranchErr::Invalid(v))
                        }
                        Err(SessionSelectorError::AmbiguousPrefix { prefix, candidates }) => {
                            Err(AttachBranchErr::Ambiguous { prefix, candidates })
                        }
                        Err(SessionSelectorError::NotFound(v)) => Err(AttachBranchErr::NotFound(v)),
                    }
                } else {
                    Ok(self.book.resolve(
                        &chain,
                        &legacy_chain,
                        &client_session_fp,
                        |sid| {
                            self.active_turns
                                .lock()
                                .ok()
                                .and_then(|at| {
                                    at.get(sid).and_then(|t| {
                                        t.inner.lock().ok().map(|i| i.client_session_fp.clone())
                                    })
                                })
                                .filter(|s| !s.is_empty())
                                .or_else(|| {
                                    self.busy_owners
                                        .lock()
                                        .ok()
                                        .and_then(|bo| bo.get(sid).cloned())
                                })
                                .unwrap_or_default()
                        },
                        |sid| {
                            self.busy_sessions
                                .lock()
                                .map(|b| b.contains(sid))
                                .unwrap_or(false)
                        },
                    ))
                }
            };

        let find_active_by_selector = |sel: &str| -> Option<(String, Arc<ActiveTurn>)> {
            let guard = self.active_turns.lock().ok()?;
            if let Some(act) = guard.get(sel) {
                return Some((sel.to_string(), act.clone()));
            }
            if sel.eq_ignore_ascii_case("latest") {
                return guard
                    .iter()
                    .filter(|(k, _)| !k.trim().is_empty())
                    .max_by_key(|(k, act)| {
                        let t0 = act.inner.lock().map(|i| i.t0).unwrap_or(0);
                        (t0, (*k).clone())
                    })
                    .map(|(k, act)| (k.clone(), act.clone()));
            }
            let mut matched: Vec<(&String, &Arc<ActiveTurn>)> =
                guard.iter().filter(|(k, _)| k.starts_with(sel)).collect();
            if matched.len() == 1 {
                let (k, act) = matched.pop()?;
                return Some((k.clone(), act.clone()));
            }
            None
        };

        let (mut branch, explicit_active_sid): (Option<BranchRecord>, Option<String>) =
            match resolve_branch(false) {
                Ok(found) => (found, None),
                Err(AttachBranchErr::Invalid(msg)) => {
                    self.release_gate(&gate_key, gate_token);
                    self.logger.record(json!({
                        "rid": rid,
                        "model": m.id,
                        "status": 400,
                        "ms": now_ms() - t0,
                        "err": format!("invalid_session:{msg}"),
                    }));
                    return (
                        HttpOutcome::Json {
                            status: StatusCode::BAD_REQUEST,
                            headers: Vec::new(),
                            body: format_error_body(
                                protocol,
                                400,
                                "invalid_request_error",
                                &format!("invalid session selector: {msg}"),
                            ),
                        },
                        Vec::new(),
                    );
                }
                Err(AttachBranchErr::Ambiguous { prefix, candidates }) => {
                    let message = SessionSelectorError::AmbiguousPrefix {
                        prefix: prefix.clone(),
                        candidates,
                    }
                    .to_string();
                    self.release_gate(&gate_key, gate_token);
                    self.logger.record(json!({
                        "rid": rid,
                        "model": m.id,
                        "status": 400,
                        "ms": now_ms() - t0,
                        "err": format!("ambiguous_session:{prefix}"),
                    }));
                    return (
                        HttpOutcome::Json {
                            status: StatusCode::BAD_REQUEST,
                            headers: Vec::new(),
                            body: format_error_body(
                                protocol,
                                400,
                                "invalid_request_error",
                                &message,
                            ),
                        },
                        Vec::new(),
                    );
                }
                Err(AttachBranchErr::NotFound(sid)) => {
                    if let Some((matched_sid, act)) = find_active_by_selector(&sid) {
                        if suspended_turn_can_resume(&act, &messages) {
                            (
                                self.book.resolve_session_selector(&matched_sid).ok(),
                                Some(matched_sid),
                            )
                        } else {
                            self.release_gate(&gate_key, gate_token);
                            self.logger.record(json!({
                                "rid": rid,
                                "model": m.id,
                                "status": 409,
                                "ms": now_ms() - t0,
                                "err": "session_busy",
                            }));
                            return (
                                HttpOutcome::Json {
                                    status: StatusCode::CONFLICT,
                                    headers: vec![("retry-after".into(), "2".into())],
                                    body: format_error_body(
                                        protocol,
                                        409,
                                        "session_busy",
                                        "session is busy; retry shortly",
                                    ),
                                },
                                Vec::new(),
                            );
                        }
                    } else if sid.eq_ignore_ascii_case("latest") {
                        (None, None)
                    } else {
                        self.release_gate(&gate_key, gate_token);
                        self.logger.record(json!({
                            "rid": rid,
                            "model": m.id,
                            "status": 404,
                            "ms": now_ms() - t0,
                            "err": "unknown_session",
                        }));
                        return (
                            HttpOutcome::Json {
                                status: StatusCode::NOT_FOUND,
                                headers: Vec::new(),
                                body: format_error_body(
                                    protocol,
                                    404,
                                    "invalid_request_error",
                                    &format!("unknown session id: {sid}"),
                                ),
                            },
                            Vec::new(),
                        );
                    }
                }
                Err(AttachBranchErr::Busy(found)) => {
                    let active_opt = self
                        .active_turns
                        .lock()
                        .ok()
                        .and_then(|at| at.get(&found.session_id).cloned());
                    let resumable = active_opt
                        .as_ref()
                        .is_some_and(|act| suspended_turn_can_resume(act, &messages));
                    if resumable {
                        let sid = found.session_id.clone();
                        (Some(*found), Some(sid))
                    } else {
                        self.release_gate(&gate_key, gate_token);
                        self.logger.record(json!({
                            "rid": rid,
                            "model": m.id,
                            "status": 409,
                            "ms": now_ms() - t0,
                            "err": "session_busy",
                        }));
                        return (
                            HttpOutcome::Json {
                                status: StatusCode::CONFLICT,
                                headers: vec![("retry-after".into(), "2".into())],
                                body: format_error_body(
                                    protocol,
                                    409,
                                    "session_busy",
                                    "session is busy; retry shortly",
                                ),
                            },
                            Vec::new(),
                        );
                    }
                }
            };
        let runtime = runtime_of(&messages);
        let context_block_available =
            body.get("tool_choice").and_then(Value::as_str) != Some("none");
        let runtime_hint = (!runtime.environment.is_empty() || !runtime.memory.is_empty())
            && context_block_available;
        let budgets = MediaBudgets {
            max_latest_images: self.cfg.max_latest_images,
            max_image_bytes: self.cfg.max_image_bytes,
            max_turn_media_bytes: self.cfg.max_turn_media_bytes,
        };

        let find_active = |br: &Option<BranchRecord>| -> Option<Arc<ActiveTurn>> {
            if let Some(sid) = explicit_active_sid.as_deref().or(explicit_sid.as_deref())
                && let Some(t) = self
                    .active_turns
                    .lock()
                    .ok()
                    .and_then(|m| m.get(sid).cloned())
            {
                return Some(t);
            }
            if let Some(b) = br
                && let Some(t) = self
                    .active_turns
                    .lock()
                    .ok()
                    .and_then(|m| m.get(&b.session_id).cloned())
            {
                return Some(t);
            }
            if explicit_sid.is_some() {
                return None;
            }
            self.turns_by_scope
                .lock()
                .ok()
                .and_then(|m| m.get(&scope).cloned())
        };

        let mut active = find_active(&branch);
        if let Some(act) = &active {
            let wait_abort = act
                .inner
                .lock()
                .map(|i| i.suspended.is_none() && i.aborted && !i.finished)
                .unwrap_or(false);
            if wait_abort {
                let _ = tokio::time::timeout(
                    Duration::from_millis(self.cfg.abort_wait_ms),
                    act.done_notify.notified(),
                )
                .await;
                branch = resolve_branch(false).ok().flatten();
                active = find_active(&branch);
            }
        }

        let entry_blocks = extract_context_blocks(&messages);
        if !entry_blocks.is_empty() {
            let active_sid = active
                .as_ref()
                .and_then(|a| a.inner.lock().ok().map(|i| i.session_id.clone()))
                .or_else(|| branch.as_ref().map(|b| b.session_id.clone()));
            self.task_ledger
                .ingest_blocks(&entry_blocks, active_sid.as_deref());
        }

        let mut was_superseded = false;
        if let Some(act) = active.clone() {
            enum SuspendAction {
                NotSuspended,
                Replay {
                    payload: Vec<Value>,
                    usage: Value,
                    session_id: String,
                    backend_id: String,
                },
                Conflict(Map<String, Value>),
                Supersede,
                Resume {
                    rx: oneshot::Receiver<HttpOutcome>,
                    sink: Arc<Mutex<TurnSink>>,
                    notify_pool_tok: Option<(String, String)>,
                    round: usize,
                },
            }

            let action = {
                let mut inner = act.inner.lock().expect("turn mutex");
                if let Some(susp) = &inner.suspended {
                    if dialogue_count == susp.request_turn_items
                        && chain.get(dialogue_count) == Some(&susp.request_chain)
                    {
                        SuspendAction::Replay {
                            payload: susp.payload.clone(),
                            usage: susp.usage.clone(),
                            session_id: inner.session_id.clone(),
                            backend_id: inner.backend_id.clone(),
                        }
                    } else {
                        let call_ids: HashSet<&str> =
                            susp.calls.iter().map(|c| c.openai_id.as_str()).collect();
                        let results: Vec<&Value> = messages
                            .iter()
                            .filter(|msg| {
                                msg.get("role").and_then(Value::as_str) == Some("tool")
                                    && msg
                                        .get("tool_call_id")
                                        .and_then(Value::as_str)
                                        .is_some_and(|id| call_ids.contains(id))
                            })
                            .collect();

                        if results.is_empty() {
                            let same_timeline = susp.request_turn_items < dialogue_count
                                && chain.get(susp.request_turn_items) == Some(&susp.request_chain);
                            if same_timeline {
                                let pnames: Vec<String> =
                                    susp.calls.iter().map(|c| c.name.clone()).collect();
                                let sample = pending_conflict_sample(
                                    &headers,
                                    &body,
                                    &messages,
                                    Some(&inner.session_id),
                                    inner.rounds,
                                    &pnames,
                                    susp.request_turn_items,
                                    dialogue_count,
                                );
                                SuspendAction::Conflict(sample)
                            } else {
                                SuspendAction::Supersede
                            }
                        } else {
                            let sid = inner.session_id.clone();
                            mcp_pool.touch_session_activity(&sid);
                            if !entry_blocks.is_empty() {
                                let _ = self.context_store.persist_context_blocks(
                                    &sid,
                                    &entry_blocks,
                                    &rid,
                                );
                            }
                            let resume_workspace = extract_request_workspace(
                                &headers,
                                &runtime.environment,
                                &messages,
                                self.book.session_workspace(&sid),
                            );
                            if let Some(ws) = resume_workspace.as_deref() {
                                self.book.set_session_workspace(&sid, ws);
                            }
                            let resume_client_fp = if !client_session_fp.is_empty() {
                                client_session_fp.as_str()
                            } else {
                                inner.client_session_fp.as_str()
                            };
                            let resume_plane = self
                                .resolve_turn_plane(
                                    &headers,
                                    header_plane.as_ref(),
                                    Some(&sid),
                                    resume_client_fp,
                                    resume_workspace.as_deref(),
                                )
                                .ok()
                                .and_then(|resolved| resolved.plane)
                                .or_else(|| mcp_pool.session_target_plane(&sid));
                            let resume_tok = mcp_pool.get_session_pool_token(&sid);
                            let latest_cp = control_plane_for(&body, mcp_only);
                            let mut latest_cp_hash = None;
                            let mut notify_pool_tok = None;
                            if let Some(tok) = &resume_tok {
                                mcp_pool.set_runtime_context(
                                    &sid,
                                    RuntimeSlot {
                                        environment: runtime.environment.clone(),
                                        memory: runtime.memory.clone(),
                                        rid: rid.clone(),
                                        extracted_at: now_ms(),
                                    },
                                );
                                mcp_pool.set_session_target_plane(&sid, resume_plane.clone());
                                let h =
                                    mcp_pool.bind_session_mcp(&sid, tok, &body, latest_cp.clone());
                                if let Some(held) = mcp_pool.get_pool_held_fp(tok)
                                    && held != h
                                {
                                    notify_pool_tok = Some((tok.clone(), h.clone()));
                                }
                                latest_cp_hash = Some(h);
                            }

                            let req_turn_items = susp.request_turn_items;
                            let extra_users: Vec<Value> =
                                post_suspend_user_messages(&messages, req_turn_items)
                                    .into_iter()
                                    .filter(|msg| {
                                        has_real_user_text(msg)
                                            || has_image_part(
                                                msg.get("content").unwrap_or(&Value::Null),
                                            )
                                    })
                                    .collect();
                            let resumed_notices = extract_resumed_notices(
                                &messages,
                                req_turn_items,
                                &inner.delivered_notice_ids,
                            );
                            let call_metas: Vec<SuspendedCallMeta> = susp
                                .calls
                                .iter()
                                .enumerate()
                                .map(|(idx, c)| SuspendedCallMeta {
                                    index: idx,
                                    name: c.name.clone(),
                                    is_live: c.is_live(),
                                })
                                .collect();
                            let read_img = classify_read_image_followup(
                                &call_metas,
                                &extra_users,
                                budgets.max_latest_images,
                                budgets.max_image_bytes,
                                budgets.max_turn_media_bytes,
                            );
                            let caps = driver.capabilities();
                            let direct_read_img = read_img.is_read_image
                                && caps.image_direct
                                && !read_img.direct_blocks.is_empty()
                                && read_img.target_call_index.is_some();

                            let (sink, rx) = TurnSink::new(
                                protocol,
                                stream,
                                rid.clone(),
                                created,
                                shown.clone(),
                            );
                            spawn_sse_keepalive(
                                &sink,
                                SSE_KEEPALIVE_INTERVAL,
                                SSE_FIRST_PAYLOAD_KEEPALIVE_DELAY,
                                Some(KeepaliveAbort::Client(client_abort.clone())),
                            );
                            set_sink_session_headers(
                                &sink,
                                &sid,
                                &inner.backend_id,
                                resume_plane.as_ref().map(|p| p.id.as_str()),
                            );
                            inner.rounds += 1;
                            inner.sink = Some(sink.clone());
                            inner.gate_key = gate_key.clone();
                            inner.gate_token = gate_token;
                            inner.latest_body = body.clone();
                            inner.latest_count = messages.len();
                            inner.latest_turn_items = dialogue_count;
                            inner.latest_chain_tail = chain.last().cloned().unwrap_or_default();
                            inner.window_tokens = estimate_window_tokens(&body);
                            inner.thought.clear();

                            let susp_taken = inner.suspended.take().unwrap();
                            let calls_len = susp_taken.calls.len();

                            if !extra_users.is_empty() && !direct_read_img {
                                let intr_why = if read_img.is_read_image {
                                    "tool-image"
                                } else {
                                    "queued-user"
                                };
                                let chars: usize = extra_users
                                    .iter()
                                    .map(|msg| {
                                        tool_text(msg.get("content").unwrap_or(&Value::Null)).len()
                                    })
                                    .sum();
                                let intr_msgs =
                                    post_suspend_user_messages(&messages, req_turn_items);
                                let sys_msgs: Vec<Value> = messages
                                    .iter()
                                    .filter(|msg| {
                                        let r =
                                            msg.get("role").and_then(Value::as_str).unwrap_or("");
                                        r == "system" || r == "developer"
                                    })
                                    .cloned()
                                    .collect();
                                inner.base_log.insert("rid".into(), json!(rid));
                                inner.base_log.insert("how".into(), json!("tool_interrupt"));
                                inner.base_log.insert("why".into(), json!(intr_why));
                                inner.base_log.insert("start".into(), json!(req_turn_items));
                                self.logger.record(json!({
                                    "rid": rid,
                                    "model": m.id,
                                    "how": "tool_interrupt",
                                    "why": intr_why,
                                    "status": 0,
                                    "ms": now_ms() - t0,
                                    "stream": stream,
                                    "round": inner.rounds,
                                    "calls": calls_len,
                                    "users": extra_users.len(),
                                    "chars": chars,
                                }));

                                let this_intr = self.clone();
                                let act_weak = Arc::downgrade(&act);
                                let cancel_ms = self.cfg.acp.interrupt_cancel_ms;
                                let timer = tokio::spawn(async move {
                                    tokio::time::sleep(Duration::from_millis(cancel_ms)).await;
                                    if let Some(a) = act_weak.upgrade() {
                                        this_intr.cancel_interrupted_turn(&a);
                                    }
                                });
                                inner.interrupt = Some(InterruptState {
                                    messages: intr_msgs,
                                    system_messages: sys_msgs,
                                    control_plane: latest_cp.text,
                                    control_plane_fp: latest_cp.fp,
                                    cp_hash: latest_cp_hash,
                                    runtime_hint,
                                    context_block_available,
                                    rid: rid.clone(),
                                    model_id: m.id.clone(),
                                    calls_total: calls_len,
                                    completed: 0,
                                    cancelled: false,
                                    timer: Some(timer),
                                    tool_results: Vec::new(),
                                });
                            }

                            let notice_blk = if inner.interrupt.is_none() {
                                format_resumed_notice_block(&resumed_notices)
                            } else {
                                None
                            };
                            let mut notice_delivered = false;

                            for (c_idx, call) in susp_taken.calls.iter().enumerate() {
                                let msg_opt = results
                                    .iter()
                                    .find(|x| {
                                        x.get("tool_call_id").and_then(Value::as_str)
                                            == Some(call.openai_id.as_str())
                                    })
                                    .copied();
                                let raw_res = msg_opt
                                    .map(|x| tool_text(x.get("content").unwrap_or(&Value::Null)))
                                    .unwrap_or_else(|| "(no tool result)".to_string());
                                let is_err = msg_opt.is_none()
                                    || msg_opt
                                        .and_then(|x| x.get("is_error"))
                                        .and_then(Value::as_bool)
                                        == Some(true);
                                if !is_err {
                                    self.task_ledger.register_handle(
                                        &raw_res,
                                        Some(&call.openai_id),
                                        Some(&sid),
                                        &call.name,
                                    );
                                }
                                let mut extra_blks = Vec::new();
                                if direct_read_img && read_img.target_call_index == Some(c_idx) {
                                    for ib in &read_img.direct_blocks {
                                        if let Ok(v) = serde_json::to_value(ib) {
                                            extra_blks.push(v);
                                        }
                                    }
                                }
                                let attach_notice =
                                    notice_blk.is_some() && !notice_delivered && call.is_live();
                                if attach_notice && let Some(nb) = &notice_blk {
                                    extra_blks.push(nb.clone());
                                }
                                let formatted =
                                    mcp_pool.answer_call(call, &raw_res, is_err, extra_blks);
                                if let Some(fmt) = &formatted
                                    && fmt.spilled
                                {
                                    self.maybe_cleanup_spill(fmt.spill_bytes);
                                }
                                if attach_notice && formatted.is_some() {
                                    notice_delivered = true;
                                }
                                if let Some(intr) = inner.interrupt.as_mut() {
                                    intr.tool_results.push(InterruptedToolResultItem {
                                        name: call.name.clone(),
                                        call_id: call.openai_id.clone(),
                                        is_error: is_err,
                                        summary: formatted
                                            .map(|f| f.text)
                                            .unwrap_or_else(|| raw_res.clone()),
                                    });
                                }
                            }

                            if inner.interrupt.is_none() {
                                if !resumed_notices.is_empty() {
                                    if notice_delivered {
                                        for n in &resumed_notices {
                                            inner.delivered_notice_ids.insert(n.block_id.clone());
                                        }
                                    } else {
                                        for n in &resumed_notices {
                                            if !inner.deferred_notices.contains(&n.pointer) {
                                                inner.deferred_notices.push(n.pointer.clone());
                                            }
                                        }
                                    }
                                }
                                let mut log_m = Map::new();
                                log_m.insert("rid".into(), json!(rid));
                                log_m.insert("model".into(), json!(m.id));
                                log_m.insert("how".into(), json!("tool_resume"));
                                if direct_read_img {
                                    log_m.insert("why".into(), json!("tool-image"));
                                    log_m.insert(
                                        "images".into(),
                                        json!(read_img.direct_blocks.len()),
                                    );
                                }
                                if notice_delivered {
                                    log_m.insert(
                                        "resumed_notices".into(),
                                        json!(resumed_notices.len()),
                                    );
                                }
                                log_m.insert("status".into(), json!(200));
                                log_m.insert("ms".into(), json!(now_ms() - t0));
                                log_m.insert("stream".into(), json!(stream));
                                log_m.insert("round".into(), json!(inner.rounds));
                                log_m.insert("calls".into(), json!(calls_len));
                                self.logger.record(Value::Object(log_m));
                            } else {
                                notify_pool_tok = None;
                            }

                            SuspendAction::Resume {
                                rx,
                                sink,
                                notify_pool_tok,
                                round: inner.rounds,
                            }
                        }
                    }
                } else {
                    SuspendAction::NotSuspended
                }
            };

            match action {
                SuspendAction::Replay {
                    payload,
                    usage,
                    session_id,
                    backend_id,
                } => {
                    self.release_gate(&gate_key, gate_token);
                    self.logger.record(json!({
                        "rid": rid,
                        "model": m.id,
                        "how": "tool_replay",
                        "status": 200,
                        "ms": now_ms() - t0,
                        "stream": stream,
                        "usage": usage,
                    }));
                    let replay_plane = mcp_pool.session_target_plane(&session_id).map(|p| p.id);
                    let (sink, rx) = TurnSink::new(protocol, stream, rid, created, shown);
                    set_sink_session_headers(
                        &sink,
                        &session_id,
                        &backend_id,
                        replay_plane.as_deref(),
                    );
                    if let Ok(mut s) = sink.lock() {
                        s.finish_tool_calls(&payload, None, &usage);
                    }
                    let outcome = rx.await.unwrap();
                    return finish_sink_outcome(outcome, sink_response_headers(&sink));
                }
                SuspendAction::Conflict(mut sample) => {
                    self.release_gate(&gate_key, gate_token);
                    sample.insert("rid".into(), json!(rid));
                    sample.insert("model".into(), json!(m.id));
                    sample.insert("status".into(), json!(409));
                    sample.insert("ms".into(), json!(now_ms() - t0));
                    sample.insert("err".into(), json!("tool call pending"));
                    self.logger.record(Value::Object(sample));
                    return (
                        HttpOutcome::Json {
                            status: StatusCode::CONFLICT,
                            headers: Vec::new(),
                            body: format_error_body(
                                protocol,
                                409,
                                "invalid_request_error",
                                "a tool call is pending; send its result first",
                            ),
                        },
                        Vec::new(),
                    );
                }
                SuspendAction::Supersede => {
                    self.supersede_suspended_turn(&act, &rid, &m.id);
                    was_superseded = true;
                    branch = resolve_branch(false).ok().flatten();
                }
                SuspendAction::Resume {
                    rx,
                    sink: resume_sink,
                    notify_pool_tok,
                    round,
                } => {
                    self.spawn_leg_abort_watcher(act.clone(), client_abort, round);
                    if let Some((tok, h)) = notify_pool_tok {
                        let pool_cl = mcp_pool.clone();
                        let rid_cl = rid.clone();
                        let mid_cl = m.id.clone();
                        tokio::spawn(async move {
                            pool_cl
                                .notify_control_plane(&tok, &h, &rid_cl, &mid_cl)
                                .await;
                        });
                    }
                    self.schedule_window_flush(&act);
                    let outcome = rx.await.unwrap_or_else(|_| HttpOutcome::Json {
                        status: StatusCode::BAD_GATEWAY,
                        headers: Vec::new(),
                        body: format_error_body(protocol, 502, "api_error", "resumed turn dropped"),
                    });
                    return finish_sink_outcome(outcome, sink_response_headers(&resume_sink));
                }
                SuspendAction::NotSuspended => {
                    self.release_gate(&gate_key, gate_token);
                    self.logger.record(json!({
                        "rid": rid,
                        "model": m.id,
                        "status": 429,
                        "ms": now_ms() - t0,
                        "err": "turn still running",
                    }));
                    return (
                        HttpOutcome::Json {
                            status: StatusCode::TOO_MANY_REQUESTS,
                            headers: Vec::new(),
                            body: format_error_body(
                                protocol,
                                429,
                                "rate_limit_error",
                                "the same turn is still running",
                            ),
                        },
                        Vec::new(),
                    );
                }
            }
        }

        let prior_branch = branch.clone();
        let prior_session_id = branch.as_ref().map(|b| b.session_id.clone());
        let prior_transcript = prior_session_id
            .as_deref()
            .map(|sid| self.book.session_transcript(sid))
            .unwrap_or_default();
        let prefix_anchor_matches = branch.as_ref().is_some_and(|b| {
            if b.v == Some(2) {
                b.turn_items
                    .is_some_and(|pos| pos < chain.len() && chain[pos] == b.chain)
            } else {
                b.items < legacy_chain.len() && legacy_chain[b.items] == b.chain
            }
        });
        let zero_prefix_attach =
            explicit_sid.is_some() && branch.is_some() && !prefix_anchor_matches;

        let mut superseded_branch: Option<BranchRecord> = None;
        let mut switched_backend = false;
        if let Some(prev_b) = &branch {
            let prev_bid = prev_b.backend.as_deref().unwrap_or_else(|| {
                self.backends
                    .first()
                    .map(|s| s.id.as_str())
                    .unwrap_or("acp")
            });
            if prev_bid != backend_slot.id {
                superseded_branch = branch.take();
                switched_backend = true;
            }
        }
        let same_point = !zero_prefix_attach
            && branch.as_ref().is_some_and(|b| {
                if b.v == Some(2) {
                    b.turn_items == Some(dialogue_count)
                } else {
                    b.items == messages.len()
                }
            });
        if same_point && let Some(b) = branch.take() {
            if b.kept == Some(true) && !b.reply.is_empty() {
                let reply = self
                    .context_store
                    .read_kept_reply(&b.session_id)
                    .unwrap_or_else(|| b.reply.clone());
                self.context_store.delete_kept_reply(&b.session_id);
                self.book.clear_kept(&b.session_id);
                let replay_usage = b.usage.unwrap_or_else(|| {
                    window_usage(
                        estimate_window_tokens(&body),
                        None,
                        Some(&reply),
                        None,
                        None,
                    )
                });
                self.release_gate(&gate_key, gate_token);
                self.logger.record(json!({
                    "rid": rid,
                    "backend": backend_slot.id,
                    "model": m.id,
                    "how": "replay",
                    "status": 200,
                    "ms": now_ms() - t0,
                    "stream": stream,
                    "usage": replay_usage,
                }));
                let replay_slot_id = b.backend.clone().unwrap_or_else(|| backend_slot.id.clone());
                let replay_ws = extract_request_workspace(
                    &headers,
                    &runtime.environment,
                    &messages,
                    self.book.session_workspace(&b.session_id),
                );
                let replay_plane = mcp_pool
                    .session_target_plane(&b.session_id)
                    .map(|p| p.id)
                    .or_else(|| {
                        self.resolve_turn_plane(
                            &headers,
                            header_plane.as_ref(),
                            Some(&b.session_id),
                            &client_session_fp,
                            replay_ws.as_deref(),
                        )
                        .ok()
                        .and_then(|resolved| resolved.plane.map(|p| p.id))
                    });
                let (sink, rx) = TurnSink::new(protocol, stream, rid, created, shown);
                set_sink_session_headers(
                    &sink,
                    &b.session_id,
                    &replay_slot_id,
                    replay_plane.as_deref(),
                );
                if let Ok(mut s) = sink.lock() {
                    s.finish_reply(&reply, &reply, None, &replay_usage);
                }
                let outcome = rx.await.unwrap();
                return finish_sink_outcome(outcome, sink_response_headers(&sink));
            }
            superseded_branch = Some(b);
        }

        let how = if branch.is_some() {
            "continue"
        } else {
            "branch"
        };
        let start = if zero_prefix_attach && branch.is_some() {
            0
        } else {
            match &branch {
                Some(b) => {
                    if b.v == Some(2) {
                        b.turn_items.unwrap_or(0)
                    } else {
                        body_messages(&messages[..b.items.min(messages.len())]).len()
                    }
                }
                None => 0,
            }
        };
        let all_branches = self.book.all();
        let kin: Vec<&BranchRecord> = if branch.is_some() {
            Vec::new()
        } else {
            all_branches
                .iter()
                .filter(|b| b.opening.as_deref() == Some(opening.as_str()))
                .collect()
        };
        let why: Option<&'static str> = if branch.is_some() {
            None
        } else if switched_backend {
            Some("backend-switch")
        } else if !kin.is_empty() || was_superseded || superseded_branch.is_some() {
            Some("fork")
        } else {
            Some("new")
        };
        let kin_items: Option<usize> = if !kin.is_empty() {
            kin.iter().map(|b| b.items).max()
        } else {
            superseded_branch.as_ref().map(|b| b.items)
        };

        let saved_client_fp = if !client_session_fp.is_empty() {
            client_session_fp.clone()
        } else {
            branch
                .as_ref()
                .or(prior_branch.as_ref())
                .and_then(|b| b.client_session_fp.clone())
                .unwrap_or_default()
        };

        let fallback_workspace = branch
            .as_ref()
            .or(prior_branch.as_ref())
            .and_then(|b| self.book.session_workspace(&b.session_id));
        let resolved_workspace = extract_request_workspace(
            &headers,
            &runtime.environment,
            &messages,
            fallback_workspace,
        );
        let plane_lookup_sid = branch
            .as_ref()
            .or(prior_branch.as_ref())
            .map(|b| b.session_id.as_str());
        let resolved_target: ResolvedPlaneTarget = match self.resolve_turn_plane(
            &headers,
            header_plane.as_ref(),
            plane_lookup_sid,
            &saved_client_fp,
            resolved_workspace.as_deref(),
        ) {
            Ok(resolved) => resolved,
            Err(err) => {
                let (status, code) = plane_error_parts(&err);
                self.release_gate(&gate_key, gate_token);
                self.logger.record(json!({
                    "rid": rid,
                    "backend": backend_slot.id,
                    "model": m.id,
                    "status": status.as_u16(),
                    "ms": now_ms() - t0,
                    "err": format!("plane_rejected:{err}"),
                }));
                return (
                    HttpOutcome::Json {
                        status,
                        headers: Vec::new(),
                        body: format_error_body(protocol, status.as_u16(), code, &err.to_string()),
                    },
                    Vec::new(),
                );
            }
        };
        let target_plane: Option<ExecutionPlaneSpec> = resolved_target.plane.clone();
        let persist_separated_or_model_plane = (resolved_target.source
            == PlaneRouteSource::HeaderOverride
            && client_mcp_header_enabled(&headers))
            || inline_model_plane_selected;
        let should_persist_session_plane = resolved_target.source
            == PlaneRouteSource::SessionBinding
            || persist_separated_or_model_plane;

        if let Some(b) = &branch {
            if let Ok(mut bs) = self.busy_sessions.lock() {
                bs.insert(b.session_id.clone());
            }
            if !saved_client_fp.is_empty()
                && let Ok(mut bo) = self.busy_owners.lock()
            {
                bo.insert(b.session_id.clone(), saved_client_fp.clone());
            }
        }

        let cp = control_plane_for(&body, mcp_only);
        let session_reloaded = branch
            .as_ref()
            .is_some_and(|b| !mcp_pool.is_session_live(&b.session_id) && context_block_available);
        let turn_body = if branch.is_some() {
            body.clone()
        } else {
            synthesize_full_body_from_transcript(&body, &prior_transcript, zero_prefix_attach)
        };
        let turn = build_turn(
            &turn_body,
            &TurnBuildOptions {
                first: branch.is_none(),
                start,
                include_assistant: branch.is_none(),
                prev_instructions_fp: branch.as_ref().and_then(|b| b.instructions_fp.clone()),
                control_plane: cp.text.clone(),
                control_plane_fp: Some(cp.fp.clone()),
                prev_control_plane_fp: branch.as_ref().and_then(|b| b.control_plane_fp.clone()),
                runtime_hint,
                session_reloaded,
                deferred_notices: branch
                    .as_ref()
                    .and_then(|b| b.deferred_notices.clone())
                    .unwrap_or_default(),
                context_block_available,
                ..Default::default()
            },
            &budgets,
        )
        .await;

        if turn.blocks.is_empty() {
            if let Some(b) = &branch {
                if let Ok(mut bs) = self.busy_sessions.lock() {
                    bs.remove(&b.session_id);
                }
                if let Ok(mut bo) = self.busy_owners.lock() {
                    bo.remove(&b.session_id);
                }
            }
            self.release_gate(&gate_key, gate_token);
            return (
                HttpOutcome::Json {
                    status: StatusCode::BAD_REQUEST,
                    headers: Vec::new(),
                    body: format_error_body(
                        protocol,
                        400,
                        "invalid_request_error",
                        "no new message for the sub-agent",
                    ),
                },
                Vec::new(),
            );
        }

        let (sink, rx) = TurnSink::new(protocol, stream, rid.clone(), created, shown);
        let trace_inbound = self.trace_recorder.enabled().then(|| {
            json!({
                "method": method,
                "url": url_path,
                "headers": headers,
                "body": body.clone(),
            })
        });

        let mut base_log = Map::new();
        base_log.insert("rid".into(), json!(rid));
        base_log.insert("backend".into(), json!(backend_slot.id));
        base_log.insert("model".into(), json!(m.id));
        base_log.insert("effort".into(), json!(m.effort));
        base_log.insert("how".into(), json!(how));
        base_log.insert("start".into(), json!(start));
        base_log.insert("why".into(), json!(why));
        base_log.insert("kin_items".into(), json!(kin_items));
        base_log.insert(
            "len_delta".into(),
            json!(kin_items.map(|ki| messages.len() as isize - ki as isize)),
        );
        base_log.insert(
            "session".into(),
            json!(branch.as_ref().map(|b| b.session_id.as_str())),
        );
        base_log.insert("sent".into(), json!(turn.stats.sent));
        base_log.insert("bytes".into(), json!(turn.stats.bytes));
        base_log.insert("prompt_bytes".into(), json!(turn.stats.bytes));
        base_log.insert("dropped_blocks".into(), json!(turn.stats.dropped_blocks));
        if turn.stats.prompt_oversize {
            base_log.insert("prompt_oversize".into(), json!(true));
        }
        base_log.insert("images".into(), json!(turn.stats.images));
        base_log.insert("cp_tools".into(), json!(cp.counts.tools));
        base_log.insert("cp_agents".into(), json!(cp.counts.agents));
        base_log.insert("cp_skills".into(), json!(cp.counts.skills));
        if let Some(spec) = &target_plane {
            base_log.insert("plane".into(), json!(spec.id));
            base_log.insert(
                "plane_source".into(),
                json!(resolved_target.source.as_str()),
            );
        }
        if let Some(ws) = &resolved_workspace {
            base_log.insert("workspace".into(), json!(ws));
        }

        let active_turn = Arc::new(ActiveTurn {
            inner: Mutex::new(ActiveTurnInner {
                session_id: branch
                    .as_ref()
                    .map(|b| b.session_id.clone())
                    .unwrap_or_default(),
                branch_session_id: branch.as_ref().map(|b| b.session_id.clone()),
                backend_id: backend_slot.id.clone(),
                scope: scope.clone(),
                opening: opening.clone(),
                opening_summary: opening_summary.clone(),
                client_session_fp: saved_client_fp.clone(),
                model: m.id.clone(),
                instructions_fp: turn.instructions_fp.clone(),
                control_plane_fp: cp.fp.clone(),
                gate_key: gate_key.clone(),
                gate_token,
                t0,
                sink: Some(sink.clone()),
                aborted: false,
                shutting_down: false,
                superseded: false,
                mcp_orphaned: false,
                activation_preempted: false,
                finished: false,
                sent: false,
                pending: Vec::new(),
                tool_suspended: false,
                window_timer: None,
                window_deadline_ms: 0,
                suspended: None,
                interrupt: None,
                checkpoint: None,
                deferred_notices: Vec::new(),
                delivered_notice_ids: HashSet::new(),
                rounds: 0,
                latest_body: body.clone(),
                latest_count: messages.len(),
                latest_turn_items: dialogue_count,
                latest_chain_tail: chain.last().cloned().unwrap_or_default(),
                window_tokens: estimate_window_tokens(&body),
                thought: String::new(),
                base_log,
            }),
            aborted_flag: AtomicBool::new(false),
            done_notify: Notify::new(),
            leg_done_notify: Notify::new(),
        });

        self.spawn_leg_abort_watcher(active_turn.clone(), client_abort.clone(), 0);

        let this = self.clone();
        let active_for_task = active_turn.clone();
        let sink_for_headers = sink.clone();
        tokio::spawn(async move {
            let finish_turn = |engine: &Arc<TurnEngine>, act: &Arc<ActiveTurn>| {
                let (sid, sc, gk, gt, activation_preempted) = {
                    let mut inner = act.inner.lock().expect("turn mutex");
                    if let Some(wt) = inner.window_timer.take() {
                        wt.abort();
                    }
                    inner.finished = true;
                    inner.suspended = None;
                    (
                        inner.session_id.clone(),
                        inner.scope.clone(),
                        inner.gate_key.clone(),
                        inner.gate_token,
                        inner.activation_preempted,
                    )
                };
                if !sid.is_empty() && !activation_preempted {
                    if let Ok(mut bs) = engine.busy_sessions.lock() {
                        bs.remove(&sid);
                    }
                    if let Ok(mut bo) = engine.busy_owners.lock() {
                        bo.remove(&sid);
                    }
                    if let Ok(mut at) = engine.active_turns.lock()
                        && at.get(&sid).is_some_and(|t| Arc::ptr_eq(t, act))
                    {
                        at.remove(&sid);
                    }
                }
                if let Some(b) = &branch {
                    if !activation_preempted {
                        if let Ok(mut bs) = engine.busy_sessions.lock() {
                            bs.remove(&b.session_id);
                        }
                        if let Ok(mut bo) = engine.busy_owners.lock() {
                            bo.remove(&b.session_id);
                        }
                    }
                }
                if let Ok(mut ts) = engine.turns_by_scope.lock()
                    && ts.get(&sc).is_some_and(|t| Arc::ptr_eq(t, act))
                {
                    ts.remove(&sc);
                }
                engine.release_gate(&gk, gt);
                if let Some(pool) = &engine.mcp_pool {
                    pool.evict_idle_mcp_sessions();
                }
                act.leg_done_notify.notify_waiters();
                act.done_notify.notify_waiters();
            };

            if !this.reserve_start().await {
                let mut b = active_for_task.inner.lock().unwrap().base_log.clone();
                finish_turn(&this, &active_for_task);
                b.insert("status".into(), json!(429));
                b.insert("ms".into(), json!(now_ms() - t0));
                b.insert("err".into(), json!("queue timeout"));
                this.logger.record(Value::Object(b));
                if let Ok(mut s) = sink.lock() {
                    s.finish_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "rate_limit_error",
                        "queue timeout; retry shortly",
                        vec![("retry-after".into(), "5".into())],
                    );
                }
                return;
            }

            if client_abort.is_aborted() {
                let mut b = active_for_task.inner.lock().unwrap().base_log.clone();
                finish_turn(&this, &active_for_task);
                b.insert("status".into(), json!(499));
                b.insert("ms".into(), json!(now_ms() - t0));
                b.insert("err".into(), json!("client_gone"));
                this.logger.record(Value::Object(b));
                return;
            }

            let mut backend_slot = backend_slot;
            let mut m = m;
            let mut driver = backend_slot.driver.clone();
            let mut cp = cp;
            let mut turn = turn;
            let mut active_body = body.clone();
            let mut active_runtime = runtime.clone();
            let mut active_target_plane = target_plane.clone();
            let mut session_rebuilt = false;
            let mut session_id = branch
                .as_ref()
                .map(|b| b.session_id.clone())
                .unwrap_or_default();
            let mut failover_candidates: Option<
                std::vec::IntoIter<(Arc<BackendSlot>, ResolvedModel)>,
            > = None;
            let mut needs_setup = true;
            let mut keepalive_started = false;
            let acc = Arc::new(Mutex::new((
                String::new(),
                String::new(),
                0usize,
                Vec::<String>::new(),
            )));
            let make_cb = |engine: Arc<TurnEngine>,
                           act: Arc<ActiveTurn>,
                           acc_ref: Arc<Mutex<(String, String, usize, Vec<String>)>>|
             -> molten_drivers::UpdateCallback {
                Box::new(move |u: Value| {
                    let mut should_cancel_intr = false;
                    let mut skip = false;
                    {
                        let mut inner = act.inner.lock().expect("turn mutex");
                        if let Some(intr) = inner.interrupt.as_mut()
                            && !intr.cancelled
                            && u.get("sessionUpdate").and_then(Value::as_str)
                                == Some("tool_call_update")
                        {
                            let st = u.get("status").and_then(Value::as_str).unwrap_or("");
                            if st == "completed" || st == "failed" {
                                intr.completed += 1;
                                if intr.completed >= intr.calls_total {
                                    should_cancel_intr = true;
                                }
                            }
                        }
                        if inner.interrupt.is_some() || inner.superseded || inner.shutting_down {
                            skip = true;
                        }
                    }
                    if should_cancel_intr {
                        engine.cancel_interrupted_turn(&act);
                    }
                    if skip {
                        return;
                    }
                    let Some(d) = delta_of(&u) else { return };
                    let sink_opt = {
                        let mut inner = act.inner.lock().expect("turn mutex");
                        if let Some(r) = &d.reasoning {
                            inner.thought.push_str(r);
                        }
                        inner.sink.clone()
                    };
                    if let Ok(mut a) = acc_ref.lock() {
                        if let Some(c) = &d.content {
                            a.0.push_str(c);
                            a.1.push_str(c);
                        }
                        if d.tool {
                            a.2 += 1;
                        }
                        if let Some(f) = d.failed {
                            a.3.push(f);
                        }
                    }
                    if let Some(sink_arc) = sink_opt
                        && let Ok(mut s) = sink_arc.lock()
                    {
                        if let Some(r) = &d.reasoning {
                            s.send_reasoning(r);
                        }
                        if let Some(c) = &d.content {
                            s.send_text(c);
                        }
                    }
                })
            };

            let result: PromptOutcome = 'attempt: loop {
                if needs_setup {
                    let sess_setup: Result<(), DriverError> = async {
                        if session_id.is_empty() {
                            session_id = this
                                .open_stateful_session(
                                    &backend_slot,
                                    &body,
                                    target_plane.as_ref(),
                                    &cp,
                                    &m.id,
                                    None,
                                    &active_for_task.aborted_flag,
                                    &rid,
                                )
                                .await?;
                            if should_persist_session_plane
                                && let Some(spec) = target_plane.as_ref()
                            {
                                this.record_explicit_session_plane(
                                    &session_id,
                                    &saved_client_fp,
                                    spec,
                                );
                            }
                            active_for_task.inner.lock().unwrap().session_id = session_id.clone();
                        } else if !mcp_pool.is_session_live(&session_id) {
                            let prev_sid = session_id.clone();
                            match this
                                .open_stateful_session(
                                    &backend_slot,
                                    &body,
                                    target_plane.as_ref(),
                                    &cp,
                                    &m.id,
                                    Some(&session_id),
                                    &active_for_task.aborted_flag,
                                    &rid,
                                )
                                .await
                            {
                                Ok(loaded_sid) => {
                                    session_id = loaded_sid;
                                    if session_id != prev_sid
                                        && let Some(vault) = this.vault_store()
                                    {
                                        vault.migrate_session(&prev_sid, &session_id);
                                    }
                                    if (session_id != prev_sid || persist_separated_or_model_plane)
                                        && should_persist_session_plane
                                        && let Some(spec) = target_plane.as_ref()
                                    {
                                        this.record_explicit_session_plane(
                                            &session_id,
                                            &saved_client_fp,
                                            spec,
                                        );
                                    }
                                    let mut inner = active_for_task.inner.lock().unwrap();
                                    inner.session_id = session_id.clone();
                                    inner.base_log.insert("loaded".into(), json!(1));
                                }
                                Err(DriverError::ClientGone) => {
                                    mcp_pool.release_live_session(&session_id, "client_gone");
                                    return Err(DriverError::ClientGone);
                                }
                                Err(_) => {
                                    let vault_staging = format!("{session_id}::vault-stage");
                                    if let Some(vault) = this.vault_store() {
                                        vault.migrate_session(&session_id, &vault_staging);
                                    }
                                    mcp_pool.release_live_session(&session_id, "resume_rebuild");
                                    let rebuild_body = synthesize_full_body_from_transcript(
                                        &body,
                                        &prior_transcript,
                                        zero_prefix_attach,
                                    );
                                    turn = build_turn(
                                        &rebuild_body,
                                        &TurnBuildOptions {
                                            first: true,
                                            start: 0,
                                            include_assistant: true,
                                            control_plane: cp.text.clone(),
                                            control_plane_fp: Some(cp.fp.clone()),
                                            runtime_hint,
                                            context_block_available,
                                            ..Default::default()
                                        },
                                        &budgets,
                                    )
                                    .await;
                                    session_id = match this
                                        .open_stateful_session(
                                            &backend_slot,
                                            &rebuild_body,
                                            target_plane.as_ref(),
                                            &cp,
                                            &m.id,
                                            None,
                                            &active_for_task.aborted_flag,
                                            &rid,
                                        )
                                        .await
                                    {
                                        Ok(new_sid) => new_sid,
                                        Err(err) => {
                                            this.move_staged_session_vault(
                                                &vault_staging,
                                                &prev_sid,
                                            );
                                            return Err(err);
                                        }
                                    };
                                    if session_id != prev_sid
                                        && let Some(vault) = this.vault_store()
                                    {
                                        vault.migrate_session(&prev_sid, &session_id);
                                    }
                                    this.move_staged_session_vault(&vault_staging, &session_id);
                                    if should_persist_session_plane
                                        && let Some(spec) = target_plane.as_ref()
                                    {
                                        this.record_explicit_session_plane(
                                            &session_id,
                                            &saved_client_fp,
                                            spec,
                                        );
                                    }
                                    let mut inner = active_for_task.inner.lock().unwrap();
                                    inner.session_id = session_id.clone();
                                    inner.instructions_fp = turn.instructions_fp.clone();
                                    inner.control_plane_fp = cp.fp.clone();
                                    inner.base_log.insert("how".into(), json!("branch"));
                                    inner.base_log.insert("why".into(), json!("session-gone"));
                                    inner.base_log.insert("start".into(), json!(0));
                                    inner.base_log.insert("sent".into(), json!(turn.stats.sent));
                                    inner
                                        .base_log
                                        .insert("bytes".into(), json!(turn.stats.bytes));
                                    inner
                                        .base_log
                                        .insert("prompt_bytes".into(), json!(turn.stats.bytes));
                                    inner.base_log.insert(
                                        "dropped_blocks".into(),
                                        json!(turn.stats.dropped_blocks),
                                    );
                                }
                            }
                        } else {
                            mcp_pool.set_session_target_plane(&session_id, target_plane.clone());
                            mcp_pool.touch_session_activity(&session_id);
                            if persist_separated_or_model_plane
                                && let Some(spec) = target_plane.as_ref()
                            {
                                this.record_explicit_session_plane(
                                    &session_id,
                                    &saved_client_fp,
                                    spec,
                                );
                            }
                            if branch.as_ref().is_some_and(|b| b.model != m.id) {
                                driver.set_model(&session_id, &m.id).await?;
                            }
                        }
                        Ok(())
                    }
                    .await;

                    if let Err(e) = sess_setup {
                        if e.is_failover_eligible()
                            && !active_for_task.aborted_flag.load(Ordering::Acquire)
                        {
                            let old_sid = session_id.clone();
                            let failed_slot = backend_slot.clone();
                            if failover_candidates.is_none() {
                                failover_candidates = Some(
                                    this.resolve_failover_candidates(
                                        &backend_slot,
                                        &requested_model,
                                        explicit_effort.as_deref(),
                                    )
                                    .into_iter(),
                                );
                            }
                            let outcome = this
                                .attempt_failover_switch(
                                    &failed_slot,
                                    &e,
                                    &old_sid,
                                    failover_candidates.as_mut().unwrap(),
                                    &prior_transcript,
                                    &body,
                                    zero_prefix_attach,
                                    target_plane.as_ref(),
                                    &budgets,
                                    runtime_hint,
                                    context_block_available,
                                    &active_for_task.aborted_flag,
                                    &rid,
                                    &mcp_pool,
                                )
                                .await;
                            match outcome {
                                FailoverSwitchOutcome::Switched(ctx) => {
                                    let FailoverSwitchedContext {
                                        slot,
                                        model,
                                        session_id: new_sid,
                                        turn: new_turn,
                                        control_plane,
                                    } = *ctx;
                                    backend_slot = slot;
                                    m = model;
                                    driver = backend_slot.driver.clone();
                                    session_id = new_sid;
                                    cp = control_plane;
                                    turn = new_turn;
                                    this.adopt_switched_session(
                                        &active_for_task,
                                        &sink,
                                        &old_sid,
                                        &backend_slot,
                                        &m,
                                        &session_id,
                                        &turn,
                                        &resolved_target,
                                        persist_separated_or_model_plane,
                                        resolved_workspace.as_deref(),
                                        &cp,
                                        &saved_client_fp,
                                        "failover",
                                    );
                                    needs_setup = false;
                                    continue 'attempt;
                                }
                                FailoverSwitchOutcome::Exhausted => {
                                    let b = active_for_task.inner.lock().unwrap().base_log.clone();
                                    finish_turn(&this, &active_for_task);
                                    this.handle_driver_failure(&backend_slot, &sink, &e, b, t0);
                                    return;
                                }
                                FailoverSwitchOutcome::Fatal(fatal_err) => {
                                    let b = active_for_task.inner.lock().unwrap().base_log.clone();
                                    finish_turn(&this, &active_for_task);
                                    this.handle_driver_failure(
                                        &backend_slot,
                                        &sink,
                                        &fatal_err,
                                        b,
                                        t0,
                                    );
                                    return;
                                }
                            }
                        }
                        let b = active_for_task.inner.lock().unwrap().base_log.clone();
                        finish_turn(&this, &active_for_task);
                        this.handle_driver_failure(&backend_slot, &sink, &e, b, t0);
                        return;
                    }
                    needs_setup = false;
                    if let Some(ws) = resolved_workspace.as_deref() {
                        this.book.set_session_workspace(&session_id, ws);
                    }
                    {
                        let mut inner = active_for_task.inner.lock().unwrap();
                        inner.session_id = session_id.clone();
                        inner.backend_id = backend_slot.id.clone();
                        inner.model = m.id.clone();
                        inner
                            .base_log
                            .insert("backend".into(), json!(backend_slot.id));
                        inner.base_log.insert("model".into(), json!(m.id));
                    }
                    set_sink_session_headers(
                        &sink,
                        &session_id,
                        &backend_slot.id,
                        target_plane.as_ref().map(|p| p.id.as_str()),
                    );
                }

                if let Ok(mut at) = this.active_turns.lock() {
                    at.insert(session_id.clone(), active_for_task.clone());
                }
                if let Ok(mut ts) = this.turns_by_scope.lock() {
                    ts.insert(scope.clone(), active_for_task.clone());
                }
                if let Ok(mut os) = this.opening_summaries.lock() {
                    os.insert(session_id.clone(), opening_summary.clone());
                }

                if let Some(pool_tok) = mcp_pool.get_session_pool_token(&session_id) {
                    mcp_pool.set_session_target_plane(&session_id, active_target_plane.clone());
                    let hash =
                        mcp_pool.bind_session_mcp(&session_id, &pool_tok, &active_body, cp.clone());
                    mcp_pool.set_runtime_context(
                        &session_id,
                        RuntimeSlot {
                            environment: active_runtime.environment.clone(),
                            memory: active_runtime.memory.clone(),
                            rid: rid.clone(),
                            extracted_at: now_ms(),
                        },
                    );
                    if let Some(held) = mcp_pool.get_pool_held_fp(&pool_tok)
                        && held != hash
                    {
                        mcp_pool
                            .notify_control_plane(&pool_tok, &hash, &rid, &m.id)
                            .await;
                    }
                }

                let blocks_to_persist = if turn.extracted_blocks.is_empty() {
                    &entry_blocks
                } else {
                    &turn.extracted_blocks
                };
                if let Some((_, written_bytes)) =
                    this.context_store
                        .persist_context_blocks(&session_id, blocks_to_persist, &rid)
                    && this.context_store.should_trigger_cleanup(written_bytes)
                {
                    let pinned = this.pinned_sessions();
                    let stats = this.context_store.cleanup_context_dirs(
                        now_ms(),
                        &this.book.all(),
                        &pinned,
                    );
                    if stats.removed > 0 {
                        this.logger.record(json!({
                            "rid": "-",
                            "how": "temp_cleaned",
                            "status": 0,
                            "spill": 0,
                            "spill_bytes": 0,
                            "context_orphans": stats.orphans_removed,
                            "context_evicted": stats.evicted,
                            "context_bytes": stats.bytes,
                            "tmp": 0,
                            "tasks": 0,
                            "mcp_log_rotated": false,
                        }));
                    }
                }

                {
                    let mut inner = active_for_task.inner.lock().unwrap();
                    inner.base_log.insert("session".into(), json!(session_id));
                    inner.sent = true;
                }

                if let Some(inbound_val) = &trace_inbound {
                    let kin_chain = branch.as_ref().and_then(|b| {
                        this.trace_chains
                            .lock()
                            .ok()
                            .and_then(|tc| tc.get(&b.session_id).cloned())
                    });
                    let div = compute_chain_divergence(&chain, kin_chain.as_deref());
                    if let Ok(mut tc) = this.trace_chains.lock() {
                        tc.insert(session_id.clone(), chain.clone());
                    }
                    let _ = this.trace_recorder.record(
                    &rid,
                    inbound_val,
                    &json!({
                        "how": how,
                        "why": why,
                        "scope": scope,
                        "opening": opening,
                        "clientSessionFp": client_session_fp,
                        "runtime": runtime,
                        "capabilities": driver.capabilities(),
                        "chain": chain,
                        "matchedPrefix": div.matched_prefix,
                        "divergenceIndex": div.divergence_index,
                        "droppedBlocks": turn.stats.dropped_blocks,
                    }),
                    &json!({
                        "sessionId": session_id,
                        "model": m.id,
                        "promptBlocks": turn.blocks,
                        "mcpPoolKind": mcp_pool.get_pool_kind(&session_id),
                        "mcpTools": mcp_pool.get_session_tools(&session_id).iter().filter_map(|t| t.get("name")).collect::<Vec<_>>(),
                    }),
                );
                }

                if !keepalive_started {
                    keepalive_started = true;
                    if let Some(sink_arc) = active_for_task
                        .inner
                        .lock()
                        .ok()
                        .and_then(|i| i.sink.clone())
                    {
                        spawn_sse_keepalive(
                            &sink_arc,
                            SSE_KEEPALIVE_INTERVAL,
                            SSE_FIRST_PAYLOAD_KEEPALIVE_DELAY,
                            Some(KeepaliveAbort::Client(client_abort.clone())),
                        );
                    }
                }
                if let Ok(mut a) = acc.lock() {
                    *a = (String::new(), String::new(), 0, Vec::new());
                }

                let mut prompt_blocks = std::mem::take(&mut turn.blocks);
                let mut prompt_res = driver
                    .prompt(
                        &session_id,
                        prompt_blocks,
                        0,
                        make_cb(this.clone(), active_for_task.clone(), acc.clone()),
                    )
                    .await;

                loop {
                    let intr_opt = {
                        let mut inner = active_for_task.inner.lock().unwrap();
                        inner.interrupt.take()
                    };
                    let Some(mut intr) = intr_opt else {
                        break;
                    };
                    if let Some(timer) = intr.timer.take() {
                        timer.abort();
                    }
                    let pending_calls = {
                        let mut inner = active_for_task.inner.lock().unwrap();
                        if let Some(wt) = inner.window_timer.take() {
                            wt.abort();
                        }
                        std::mem::take(&mut inner.pending)
                    };
                    for c in pending_calls {
                        mcp_pool.answer_call(
                            &c,
                            "turn interrupted by a new user message",
                            true,
                            Vec::new(),
                        );
                    }
                    let aborted_or_gone = {
                        let i = active_for_task.inner.lock().unwrap();
                        i.aborted || i.superseded || i.mcp_orphaned
                    };
                    if aborted_or_gone {
                        break;
                    }
                    if let Some(pool_tok) = mcp_pool.get_session_pool_token(&session_id)
                        && let Some(cp_h) = &intr.cp_hash
                        && mcp_pool.get_pool_held_fp(&pool_tok).as_ref() != Some(cp_h)
                    {
                        mcp_pool
                            .notify_control_plane(&pool_tok, cp_h, &intr.rid, &intr.model_id)
                            .await;
                    }

                    let mut pending_deferred = {
                        let mut inner = active_for_task.inner.lock().unwrap();
                        std::mem::take(&mut inner.deferred_notices)
                    };
                    if intr.cancelled && intr.completed < intr.calls_total {
                        let summary = format_interrupted_tool_results_summary(&intr.tool_results);
                        if !summary.is_empty() {
                            pending_deferred.push(summary);
                        }
                    }
                    let prev_inst = active_for_task
                        .inner
                        .lock()
                        .unwrap()
                        .instructions_fp
                        .clone();
                    let prev_cp = active_for_task
                        .inner
                        .lock()
                        .unwrap()
                        .control_plane_fp
                        .clone();
                    let mut combined_msgs = intr.system_messages;
                    combined_msgs.extend(intr.messages);

                    let extra_turn = build_turn(
                        &json!({ "messages": combined_msgs }),
                        &TurnBuildOptions {
                            first: false,
                            start: 0,
                            include_assistant: false,
                            prev_instructions_fp: Some(prev_inst),
                            control_plane: intr.control_plane,
                            control_plane_fp: Some(intr.control_plane_fp.clone()),
                            prev_control_plane_fp: Some(prev_cp),
                            runtime_hint: intr.runtime_hint,
                            deferred_notices: pending_deferred,
                            context_block_available: intr.context_block_available,
                            ..Default::default()
                        },
                        &budgets,
                    )
                    .await;

                    let _ = this.context_store.persist_context_blocks(
                        &session_id,
                        &extra_turn.extracted_blocks,
                        &intr.rid,
                    );
                    if let Ok(mut a) = acc.lock() {
                        *a = (String::new(), String::new(), 0, Vec::new());
                    }
                    {
                        let mut inner = active_for_task.inner.lock().unwrap();
                        inner.instructions_fp = extra_turn.instructions_fp;
                        inner.control_plane_fp = intr.control_plane_fp;
                        inner.thought.clear();
                        inner
                            .base_log
                            .insert("sent".into(), json!(extra_turn.stats.sent));
                        inner
                            .base_log
                            .insert("bytes".into(), json!(extra_turn.stats.bytes));
                        inner
                            .base_log
                            .insert("prompt_bytes".into(), json!(extra_turn.stats.bytes));
                        inner.base_log.insert(
                            "dropped_blocks".into(),
                            json!(extra_turn.stats.dropped_blocks),
                        );
                        inner
                            .base_log
                            .insert("images".into(), json!(extra_turn.stats.images));
                    }
                    prompt_blocks = extra_turn.blocks;
                    prompt_res = driver
                        .prompt(
                            &session_id,
                            prompt_blocks,
                            0,
                            make_cb(this.clone(), active_for_task.clone(), acc.clone()),
                        )
                        .await;
                }

                let (is_superseded, is_orphaned, is_shutting_down) = {
                    let i = active_for_task.inner.lock().unwrap();
                    (i.superseded, i.mcp_orphaned, i.shutting_down)
                };

                if is_superseded {
                    let mut b = active_for_task.inner.lock().unwrap().base_log.clone();
                    this.discard_failed_turn_session(session_id, &active_for_task);
                    finish_turn(&this, &active_for_task);
                    b.insert("status".into(), json!(0));
                    b.insert("ms".into(), json!(now_ms() - t0));
                    b.insert("err".into(), json!("superseded by rewind"));
                    this.logger.record(Value::Object(b));
                    return;
                }
                if is_orphaned {
                    let mut b = active_for_task.inner.lock().unwrap().base_log.clone();
                    this.discard_failed_turn_session(session_id, &active_for_task);
                    finish_turn(&this, &active_for_task);
                    b.insert("status".into(), json!(0));
                    b.insert("ms".into(), json!(now_ms() - t0));
                    b.insert("err".into(), json!("mcp_call_cancelled"));
                    this.logger.record(Value::Object(b));
                    return;
                }
                if is_shutting_down {
                    finish_turn(&this, &active_for_task);
                    return;
                }

                match prompt_res {
                    Ok(r) => break r,
                    Err(e) => {
                        let mut err_to_report = e;
                        if !session_rebuilt
                            && err_to_report.is_session_rebuild_eligible()
                            && !active_for_task.aborted_flag.load(Ordering::Acquire)
                            && !this.shutting_down.load(Ordering::Acquire)
                        {
                            let rebuild_ctx = {
                                let inner = active_for_task.inner.lock().unwrap();
                                let sink_ready = inner.sink.as_ref().is_some_and(|s| {
                                    s.lock()
                                        .map(|g| !g.finished && !g.has_semantic_payload)
                                        .unwrap_or(false)
                                });
                                if sink_ready
                                    && inner.suspended.is_none()
                                    && inner.pending.is_empty()
                                    && !inner.aborted
                                    && !inner.superseded
                                    && !inner.mcp_orphaned
                                    && !inner.shutting_down
                                {
                                    Some((
                                        inner.sink.clone().unwrap(),
                                        inner.latest_body.clone(),
                                        inner.deferred_notices.clone(),
                                        inner
                                            .base_log
                                            .get("rid")
                                            .and_then(Value::as_str)
                                            .unwrap_or(&rid)
                                            .to_string(),
                                    ))
                                } else {
                                    None
                                }
                            };
                            if let Some((cur_sink, latest_body, deferred_notices, cur_rid)) =
                                rebuild_ctx
                            {
                                session_rebuilt = true;
                                let old_sid = session_id.clone();
                                let effective_plane = (!old_sid.is_empty())
                                    .then(|| mcp_pool.session_target_plane(&old_sid))
                                    .flatten()
                                    .or_else(|| active_target_plane.clone());
                                let rebuild_body = synthesize_full_body_from_transcript(
                                    &latest_body,
                                    &prior_transcript,
                                    zero_prefix_attach,
                                );
                                let rebuild_messages = rebuild_body
                                    .get("messages")
                                    .and_then(Value::as_array)
                                    .cloned()
                                    .unwrap_or_default();
                                let rebuild_runtime = runtime_of(&rebuild_messages);
                                let rebuild_ctx_avail =
                                    rebuild_body.get("tool_choice").and_then(Value::as_str)
                                        != Some("none");
                                let rebuild_runtime_hint =
                                    (!rebuild_runtime.environment.is_empty()
                                        || !rebuild_runtime.memory.is_empty())
                                        && rebuild_ctx_avail;
                                let rebuild_cp =
                                    control_plane_for(&rebuild_body, backend_slot.mcp_only);
                                let rebuild_turn = build_turn(
                                    &rebuild_body,
                                    &TurnBuildOptions {
                                        first: true,
                                        start: 0,
                                        include_assistant: true,
                                        control_plane: rebuild_cp.text.clone(),
                                        control_plane_fp: Some(rebuild_cp.fp.clone()),
                                        runtime_hint: rebuild_runtime_hint,
                                        deferred_notices,
                                        context_block_available: rebuild_ctx_avail,
                                        ..Default::default()
                                    },
                                    &budgets,
                                )
                                .await;
                                if !rebuild_turn.blocks.is_empty() {
                                    match this
                                        .open_stateful_session(
                                            &backend_slot,
                                            &rebuild_body,
                                            effective_plane.as_ref(),
                                            &rebuild_cp,
                                            &m.id,
                                            None,
                                            &active_for_task.aborted_flag,
                                            &cur_rid,
                                        )
                                        .await
                                    {
                                        Ok(new_sid) => {
                                            this.logger.record(json!({
                                                "rid": cur_rid,
                                                "backend": backend_slot.id,
                                                "model": m.id,
                                                "how": "session_rebuild_retry",
                                                "status": 0,
                                                "old_session": old_sid,
                                                "session": new_sid,
                                                "err": err_to_report.to_string(),
                                            }));
                                            if let Ok(mut inner) = active_for_task.inner.lock() {
                                                inner.deferred_notices.clear();
                                            }
                                            let had_explicit_plane_binding = (!old_sid.is_empty()
                                                && this.book.plane_binding(&old_sid).is_some())
                                                || persist_separated_or_model_plane;
                                            session_id = new_sid;
                                            cp = rebuild_cp;
                                            turn = rebuild_turn;
                                            active_body = rebuild_body;
                                            active_runtime = rebuild_runtime;
                                            active_target_plane = effective_plane.clone();
                                            let rebuild_resolved_plane = ResolvedPlaneTarget {
                                                plane: effective_plane,
                                                source: resolved_target.source,
                                                matched_workspace: resolved_target
                                                    .matched_workspace
                                                    .clone(),
                                            };
                                            this.adopt_switched_session(
                                                &active_for_task,
                                                &cur_sink,
                                                &old_sid,
                                                &backend_slot,
                                                &m,
                                                &session_id,
                                                &turn,
                                                &rebuild_resolved_plane,
                                                had_explicit_plane_binding,
                                                resolved_workspace.as_deref(),
                                                &cp,
                                                &saved_client_fp,
                                                "session-rebuild",
                                            );
                                            if !old_sid.is_empty() && old_sid != session_id {
                                                this.discard_failed_turn_session(
                                                    old_sid,
                                                    &active_for_task,
                                                );
                                            }
                                            continue 'attempt;
                                        }
                                        Err(open_err) => {
                                            err_to_report = open_err;
                                        }
                                    }
                                }
                            }
                        }
                        let can_failover = err_to_report.is_failover_eligible()
                            && !active_for_task.aborted_flag.load(Ordering::Acquire)
                            && !this.shutting_down.load(Ordering::Acquire)
                            && sink
                                .lock()
                                .map(|s| !s.has_semantic_payload)
                                .unwrap_or(false)
                            && !active_for_task
                                .inner
                                .lock()
                                .map(|i| i.tool_suspended)
                                .unwrap_or(true);
                        if can_failover {
                            let old_sid = session_id.clone();
                            let failed_slot = backend_slot.clone();
                            if failover_candidates.is_none() {
                                failover_candidates = Some(
                                    this.resolve_failover_candidates(
                                        &backend_slot,
                                        &requested_model,
                                        explicit_effort.as_deref(),
                                    )
                                    .into_iter(),
                                );
                            }
                            let outcome = this
                                .attempt_failover_switch(
                                    &failed_slot,
                                    &err_to_report,
                                    &old_sid,
                                    failover_candidates.as_mut().unwrap(),
                                    &prior_transcript,
                                    &body,
                                    zero_prefix_attach,
                                    target_plane.as_ref(),
                                    &budgets,
                                    runtime_hint,
                                    context_block_available,
                                    &active_for_task.aborted_flag,
                                    &rid,
                                    &mcp_pool,
                                )
                                .await;
                            match outcome {
                                FailoverSwitchOutcome::Switched(ctx) => {
                                    let FailoverSwitchedContext {
                                        slot,
                                        model,
                                        session_id: new_sid,
                                        turn: new_turn,
                                        control_plane,
                                    } = *ctx;
                                    backend_slot = slot;
                                    m = model;
                                    driver = backend_slot.driver.clone();
                                    session_id = new_sid;
                                    cp = control_plane;
                                    turn = new_turn;
                                    this.adopt_switched_session(
                                        &active_for_task,
                                        &sink,
                                        &old_sid,
                                        &backend_slot,
                                        &m,
                                        &session_id,
                                        &turn,
                                        &resolved_target,
                                        persist_separated_or_model_plane,
                                        resolved_workspace.as_deref(),
                                        &cp,
                                        &saved_client_fp,
                                        "failover",
                                    );
                                    continue 'attempt;
                                }
                                FailoverSwitchOutcome::Fatal(fatal_err) => {
                                    err_to_report = fatal_err;
                                }
                                FailoverSwitchOutcome::Exhausted => {}
                            }
                        }
                        let (cur_sink, mut b) = {
                            let mut i = active_for_task.inner.lock().unwrap();
                            (i.sink.take(), i.base_log.clone())
                        };
                        this.discard_failed_turn_session(session_id.clone(), &active_for_task);
                        finish_turn(&this, &active_for_task);
                        if let Some(s_arc) = cur_sink {
                            this.handle_driver_failure(
                                &backend_slot,
                                &s_arc,
                                &err_to_report,
                                b,
                                t0,
                            );
                        } else {
                            b.insert("status".into(), json!(502));
                            b.insert("ms".into(), json!(now_ms() - t0));
                            b.insert("err".into(), json!(err_to_report.to_string()));
                            this.logger.record(Value::Object(b));
                        }
                        return;
                    }
                }
            };

            let is_aborted = active_for_task
                .inner
                .lock()
                .map(|i| i.aborted)
                .unwrap_or(false);
            let (mut text, streamed, tools_count, failed_tools) =
                acc.lock().map(|g| g.clone()).unwrap_or_default();
            let answered = !text.trim().is_empty() || !result.response.trim().is_empty();

            if result.stop_reason.as_deref() == Some("cancelled") {
                let (cur_sink, mut b) = {
                    let mut i = active_for_task.inner.lock().unwrap();
                    (i.sink.take(), i.base_log.clone())
                };
                this.discard_failed_turn_session(session_id, &active_for_task);
                finish_turn(&this, &active_for_task);
                if is_aborted {
                    b.insert("status".into(), json!(499));
                    b.insert("ms".into(), json!(now_ms() - t0));
                    b.insert("err".into(), json!("client_gone"));
                    this.logger.record(Value::Object(b));
                } else {
                    b.insert("status".into(), json!(504));
                    b.insert("ms".into(), json!(now_ms() - t0));
                    b.insert("err".into(), json!("cancelled"));
                    this.logger.record(Value::Object(b));
                    if let Some(s_arc) = cur_sink
                        && let Ok(mut s) = s_arc.lock()
                    {
                        s.finish_error(
                            StatusCode::GATEWAY_TIMEOUT,
                            "api_error",
                            "the turn was cancelled",
                            Vec::new(),
                        );
                    }
                }
                return;
            }

            if !failed_tools.is_empty() && !answered {
                let joined = failed_tools.join(",");
                let (cur_sink, mut b) = {
                    let mut i = active_for_task.inner.lock().unwrap();
                    (i.sink.take(), i.base_log.clone())
                };
                this.discard_failed_turn_session(session_id, &active_for_task);
                finish_turn(&this, &active_for_task);
                b.insert("status".into(), json!(422));
                b.insert("ms".into(), json!(now_ms() - t0));
                b.insert("err".into(), json!(format!("tool_failed:{joined}")));
                this.logger.record(Value::Object(b));
                if let Some(s_arc) = cur_sink
                    && let Ok(mut s) = s_arc.lock()
                {
                    s.finish_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "invalid_request_error",
                        &format!(
                            "the sub-agent's tool calls failed: {}",
                            failed_tools.join(", ")
                        ),
                        Vec::new(),
                    );
                }
                return;
            }

            if !answered {
                let (cur_sink, mut b) = {
                    let mut i = active_for_task.inner.lock().unwrap();
                    (i.sink.take(), i.base_log.clone())
                };
                this.discard_failed_turn_session(session_id, &active_for_task);
                finish_turn(&this, &active_for_task);
                b.insert("status".into(), json!(502));
                b.insert("ms".into(), json!(now_ms() - t0));
                b.insert("err".into(), json!("empty"));
                this.logger.record(Value::Object(b));
                if let Some(s_arc) = cur_sink
                    && let Ok(mut s) = s_arc.lock()
                {
                    s.finish_error(
                        StatusCode::BAD_GATEWAY,
                        "api_error",
                        "upstream harness returned no answer",
                        Vec::new(),
                    );
                }
                return;
            }

            if text.is_empty() && !result.response.is_empty() {
                text = result.response;
            }

            let (
                win_toks,
                thought,
                latest_count,
                latest_turn_items,
                latest_chain_tail,
                inst_fp,
                cp_fp,
                def_notices,
                rounds,
                cur_sink,
                mut b_log,
                cur_aborted,
            ) = {
                let mut i = active_for_task.inner.lock().unwrap();
                (
                    i.window_tokens,
                    i.thought.clone(),
                    i.latest_count,
                    i.latest_turn_items,
                    i.latest_chain_tail.clone(),
                    i.instructions_fp.clone(),
                    i.control_plane_fp.clone(),
                    i.deferred_notices.clone(),
                    i.rounds,
                    i.sink.take(),
                    i.base_log.clone(),
                    i.aborted,
                )
            };

            let raw_acp_usage = result.usage.as_ref().map(acp_usage_value);
            let usage = window_usage(
                win_toks,
                result.usage.as_ref(),
                Some(&text),
                (!thought.is_empty()).then_some(thought.as_str()),
                None,
            );

            if let Some(prev_b) = &branch
                && prev_b.session_id != session_id
            {
                this.context_store.delete_kept_reply(&prev_b.session_id);
                this.book.drop_session(&prev_b.session_id);
                this.discard_session(prev_b.session_id.clone());
                if prior_session_id.as_deref() == Some(prev_b.session_id.as_str())
                    && !prior_transcript.is_empty()
                {
                    this.book
                        .record_transcript(&prev_b.session_id, &prior_transcript);
                }
            }
            if let Some(sup_b) = &superseded_branch
                && sup_b.session_id != session_id
            {
                this.book.drop_session(&sup_b.session_id);
                this.discard_session(sup_b.session_id.clone());
                if prior_session_id.as_deref() == Some(sup_b.session_id.as_str())
                    && !prior_transcript.is_empty()
                {
                    this.book
                        .record_transcript(&sup_b.session_id, &prior_transcript);
                }
            }

            if cur_aborted {
                this.context_store.write_kept_reply(&session_id, &text);
            } else {
                this.context_store.delete_kept_reply(&session_id);
            }

            if this.trace_recorder.enabled() {
                let mut next_fps = fps.clone();
                next_fps.extend(fingerprints(&[json!({
                    "role": "assistant",
                    "content": text,
                })]));
                if let Ok(mut tc) = this.trace_chains.lock() {
                    tc.insert(session_id.clone(), chain_of(&next_fps));
                }
            }

            mcp_pool.touch_session_activity(&session_id);
            let reply_preview: String = text.chars().take(8000).collect();
            let latest_messages = active_for_task
                .inner
                .lock()
                .ok()
                .and_then(|i| {
                    i.latest_body
                        .get("messages")
                        .and_then(Value::as_array)
                        .cloned()
                })
                .unwrap_or_else(|| messages.clone());
            let mut turn_dialogue = body_messages(&latest_messages);
            turn_dialogue.push(json!({
                "role": "assistant",
                "content": text.clone(),
            }));
            let branch_turn_items = if zero_prefix_attach {
                let prior_len = prior_transcript.len();
                let switched_sid = prior_session_id
                    .as_deref()
                    .is_some_and(|prev| !prev.is_empty() && prev != session_id);
                if switched_sid && prior_len > 0 {
                    this.book.record_transcript(&session_id, &prior_transcript);
                }
                this.book
                    .append_transcript_messages(&session_id, &turn_dialogue);
                let mut merged = if prior_len > 0 {
                    prior_transcript.clone()
                } else {
                    Vec::new()
                };
                merged.extend(turn_dialogue.iter().cloned());
                merged
                    .iter()
                    .filter(|m| m.get("role").and_then(Value::as_str) != Some("assistant"))
                    .count()
                    .max(1)
            } else {
                this.book.record_transcript(&session_id, &turn_dialogue);
                latest_turn_items
            };
            this.book.put(BranchRecord {
                session_id: session_id.clone(),
                items: latest_count,
                turn_items: Some(branch_turn_items),
                v: Some(2),
                chain: latest_chain_tail,
                reply: reply_preview,
                usage: Some(usage.clone()),
                model: m.id.clone(),
                backend: Some(backend_slot.id.clone()),
                at: now_ms(),
                instructions_fp: Some(inst_fp),
                control_plane_fp: Some(cp_fp),
                opening: Some(opening),
                client_session_fp: (!saved_client_fp.is_empty()).then_some(saved_client_fp),
                kept: cur_aborted.then_some(true),
                deferred_notices: (!def_notices.is_empty()).then_some(def_notices),
                archived_at: None,
            });
            backend_slot.record_success();
            finish_turn(&this, &active_for_task);

            if cur_aborted {
                b_log.insert("status".into(), json!(499));
                b_log.insert("ms".into(), json!(now_ms() - t0));
                b_log.insert("err".into(), json!("client_gone"));
                b_log.insert("kept".into(), json!(true));
                b_log.insert("usage".into(), usage);
                if let Some(au) = raw_acp_usage {
                    b_log.insert("acp_usage".into(), au);
                }
                this.logger.record(Value::Object(b_log));
                return;
            }

            let cur_stream = cur_sink
                .as_ref()
                .and_then(|s| s.lock().ok().map(|g| g.stream))
                .unwrap_or(stream);
            b_log.insert("status".into(), json!(200));
            b_log.insert("ms".into(), json!(now_ms() - t0));
            b_log.insert("stream".into(), json!(cur_stream));
            b_log.insert("tools".into(), json!(tools_count));
            b_log.insert("usage".into(), usage.clone());
            if let Some(au) = raw_acp_usage {
                b_log.insert("acp_usage".into(), au);
            }
            b_log.insert("rounds".into(), json!(rounds));
            this.logger.record(Value::Object(b_log));

            if let Some(s_arc) = cur_sink
                && let Ok(mut s) = s_arc.lock()
            {
                let rest = if text.len() > streamed.len() {
                    &text[streamed.len()..]
                } else {
                    ""
                };
                s.finish_reply(
                    &text,
                    rest,
                    (!thought.is_empty()).then_some(thought.as_str()),
                    &usage,
                );
            }
        });

        let outcome = rx.await.unwrap_or_else(|_| HttpOutcome::Json {
            status: StatusCode::BAD_GATEWAY,
            headers: Vec::new(),
            body: format_error_body(protocol, 502, "api_error", "turn dropped"),
        });
        finish_sink_outcome(outcome, sink_response_headers(&sink_for_headers))
    }

    async fn handle_gemini_api_request(
        self: &Arc<Self>,
        protocol: DownstreamProtocol,
        body: Value,
        rid: String,
        t0: i64,
        client_aborted: Arc<AtomicBool>,
    ) -> HttpOutcome {
        let Some(api) = self.gemini_api.clone() else {
            return HttpOutcome::Json {
                status: StatusCode::BAD_GATEWAY,
                headers: Vec::new(),
                body: format_error_body(
                    protocol,
                    502,
                    "api_error",
                    "gemini api client not configured",
                ),
            };
        };
        let mut h = Sha256::new();
        h.update(
            body.get("messages")
                .map(Value::to_string)
                .unwrap_or_default()
                .as_bytes(),
        );
        let conv_key = hex::encode(h.finalize())[..16].to_string();
        let (gate_token, _) = match self.acquire_gate(&conv_key, &client_aborted).await {
            Ok(g) => g,
            Err(_) => {
                return HttpOutcome::Json {
                    status: StatusCode::TOO_MANY_REQUESTS,
                    headers: vec![("retry-after".into(), "2".into())],
                    body: format_error_body(
                        protocol,
                        429,
                        "rate_limit_error",
                        "another request in the same session is still in flight; retry shortly",
                    ),
                };
            }
        };

        let model = body
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let stream = body.get("stream").and_then(Value::as_bool) == Some(true);
        let created = now_ms() / 1000;
        let (sink, rx) = TurnSink::new(protocol, stream, rid.clone(), created, model.clone());
        let this = self.clone();

        tokio::spawn(async move {
            let (gem_req, stats) =
                convert_openai_to_gemini(api.http_client(), &body, &this.cfg).await;
            if !this.reserve_start().await {
                this.release_gate(&conv_key, gate_token);
                if let Ok(mut s) = sink.lock() {
                    s.finish_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "rate_limit_error",
                        "queue timeout; retry shortly",
                        vec![("retry-after".into(), "5".into())],
                    );
                }
                return;
            }

            if stream {
                spawn_sse_keepalive(
                    &sink,
                    SSE_KEEPALIVE_INTERVAL,
                    SSE_FIRST_PAYLOAD_KEEPALIVE_DELAY,
                    Some(KeepaliveAbort::Flag(client_aborted.clone())),
                );
                let mut acc_text = String::new();
                let mut acc_calls = Vec::new();
                let mut last_usage = json!({
                    "prompt_tokens": 0,
                    "completion_tokens": 0,
                    "total_tokens": 0,
                });
                let res = api
                    .stream_chunks(&model, &gem_req, |chunk| {
                        let (txt, mut calls, u_opt) = extract_gemini_chunk(&chunk);
                        if !txt.is_empty() {
                            acc_text.push_str(&txt);
                            if let Ok(mut s) = sink.lock() {
                                s.send_text(&txt);
                            }
                        }
                        acc_calls.append(&mut calls);
                        if let Some(u) = u_opt {
                            last_usage = u;
                        }
                    })
                    .await;
                this.release_gate(&conv_key, gate_token);
                match res {
                    Ok(()) => {
                        this.record_upstream_success();
                        this.logger.record(json!({
                            "rid": rid,
                            "model": model,
                            "status": 200,
                            "ms": now_ms() - t0,
                            "stream": true,
                            "in_bytes": stats.bytes,
                            "clipped_media": stats.clipped_media,
                            "clipped_turns": stats.clipped_turns,
                        }));
                        if let Ok(mut s) = sink.lock() {
                            if !acc_calls.is_empty() {
                                s.finish_tool_calls(&acc_calls, None, &last_usage);
                            } else {
                                s.finish_reply(&acc_text, "", None, &last_usage);
                            }
                        }
                    }
                    Err(e) => {
                        this.handle_api_http_error(&sink, e, &rid, &model, t0, stats.bytes);
                    }
                }
            } else {
                let res = api.generate(&model, &gem_req).await;
                this.release_gate(&conv_key, gate_token);
                match res {
                    Ok(chunk) => {
                        let (txt, calls, u_opt) = extract_gemini_chunk(&chunk);
                        let usage = u_opt.unwrap_or_else(|| {
                            json!({
                                "prompt_tokens": 0,
                                "completion_tokens": 0,
                                "total_tokens": 0,
                            })
                        });
                        this.record_upstream_success();
                        this.logger.record(json!({
                            "rid": rid,
                            "model": model,
                            "status": 200,
                            "ms": now_ms() - t0,
                            "stream": false,
                            "in_bytes": stats.bytes,
                            "clipped_media": stats.clipped_media,
                            "clipped_turns": stats.clipped_turns,
                            "usage": usage,
                        }));
                        if let Ok(mut s) = sink.lock() {
                            if !calls.is_empty() {
                                s.finish_tool_calls(&calls, None, &usage);
                            } else {
                                s.finish_reply(&txt, "", None, &usage);
                            }
                        }
                    }
                    Err(e) => {
                        this.handle_api_http_error(&sink, e, &rid, &model, t0, stats.bytes);
                    }
                }
            }
        });

        rx.await.unwrap_or_else(|_| HttpOutcome::Json {
            status: StatusCode::BAD_GATEWAY,
            headers: Vec::new(),
            body: format_error_body(protocol, 502, "api_error", "api turn dropped"),
        })
    }

    fn handle_api_http_error(
        &self,
        sink: &Arc<Mutex<TurnSink>>,
        err: DriverError,
        rid: &str,
        model: &str,
        t0: i64,
        in_bytes: usize,
    ) {
        let (status, message, retry_after_ms) = match err {
            DriverError::UpstreamHttp {
                status,
                message,
                retry_after_ms,
            } => (status, message, retry_after_ms),
            other => (0, other.to_string(), None),
        };
        self.logger.record(json!({
            "rid": rid,
            "model": model,
            "status": status,
            "ms": now_ms() - t0,
            "err": message,
            "in_bytes": in_bytes,
        }));
        let Ok(mut s) = sink.lock() else { return };
        if status == 401 {
            self.cool_down(600_000, "unauthorized");
            s.finish_error(
                StatusCode::FAILED_DEPENDENCY,
                "invalid_request_error",
                "upstream unauthorized; stopped, not retried",
                Vec::new(),
            );
        } else if status == 403 {
            self.cool_down(600_000, "forbidden");
            s.finish_error(
                StatusCode::FAILED_DEPENDENCY,
                "invalid_request_error",
                &format!("upstream forbidden: {message}; stopped, not retried"),
                Vec::new(),
            );
        } else if status == 429 {
            let cool = retry_after_ms
                .unwrap_or(30_000)
                .clamp(60_000, 7 * 24 * 3600 * 1000);
            self.cool_down(cool as i64, "rate_limited");
            let secs = cool.div_ceil(1000);
            s.finish_error(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit_error",
                &format!("upstream quota/rate limit: {message}"),
                vec![("retry-after".into(), secs.to_string())],
            );
        } else {
            self.record_upstream_failure();
            s.finish_error(
                StatusCode::BAD_GATEWAY,
                "api_error",
                &format!("upstream error: {message}"),
                Vec::new(),
            );
        }
    }

    pub fn maybe_cleanup_spill(&self, bytes_written: usize) {
        let should_run = if let Ok(mut acc) = self.spill_stats_acc.lock() {
            acc.0 += 1;
            acc.1 += bytes_written;
            let f_trig = self
                .cfg
                .acp
                .spill_max_files
                .map(|m| 25.min(1.max(m / 2)))
                .unwrap_or(25);
            let b_trig = self
                .cfg
                .acp
                .spill_max_bytes
                .map(|m| (8 * 1024 * 1024).min(1.max((m / 2) as usize)))
                .unwrap_or(8 * 1024 * 1024);
            if acc.0 >= f_trig || acc.1 >= b_trig {
                *acc = (0, 0);
                true
            } else {
                false
            }
        } else {
            false
        };
        if should_run {
            let ttl_ms = self.cfg.acp.spill_retention_hours.map(|h| h * 3_600_000);
            let stats = cleanup_spill_files(
                &self.dir,
                ttl_ms,
                self.cfg.acp.spill_max_files,
                self.cfg.acp.spill_max_bytes,
                now_ms(),
            );
            if stats.removed > 0 {
                self.logger.record(json!({
                    "rid": "-",
                    "how": "temp_cleaned",
                    "status": 0,
                    "spill": stats.removed,
                    "spill_bytes": stats.bytes,
                    "context_orphans": 0,
                    "context_evicted": 0,
                    "context_bytes": 0,
                    "tmp": 0,
                    "tasks": 0,
                    "mcp_log_rotated": false,
                }));
            }
        }
    }

    pub fn pinned_sessions(&self) -> HashSet<String> {
        let mut pinned = HashSet::new();
        if let Some(pool) = &self.mcp_pool {
            for s in pool.get_health_stats().live {
                pinned.insert(s);
            }
            for s in pool.get_session_ids() {
                pinned.insert(s);
            }
        }
        if let Ok(bs) = self.busy_sessions.lock() {
            pinned.extend(bs.iter().cloned());
        }
        if let Ok(cs) = self.cleaning_sessions.lock() {
            pinned.extend(cs.iter().cloned());
        }
        if let Ok(at) = self.active_turns.lock() {
            for t in at.values() {
                if let Ok(i) = t.inner.lock() {
                    if !i.session_id.is_empty() {
                        pinned.insert(i.session_id.clone());
                    }
                    if let Some(bsid) = &i.branch_session_id {
                        pinned.insert(bsid.clone());
                    }
                }
            }
        }
        pinned
    }

    pub fn sweep_runtime(self: &Arc<Self>) -> Option<Value> {
        if self.backends.is_empty() {
            return None;
        }
        let now = now_ms();
        let idle_ms = (self.cfg.acp.archive_after_days * 86_400_000) as i64;
        let mut archived = 0usize;
        let mut kept = 0usize;

        for b in self.book.all() {
            let is_busy = self
                .busy_sessions
                .lock()
                .map(|s| s.contains(&b.session_id))
                .unwrap_or(false);
            if is_busy || now - b.at < idle_ms {
                kept += 1;
                continue;
            }
            self.book.archive(&b.session_id);
            self.discard_session(b.session_id.clone());
            archived += 1;
            self.logger.record(json!({
                "rid": "-",
                "model": b.model,
                "how": "archived",
                "status": 0,
                "ms": 0,
                "session": b.session_id,
            }));
        }

        if let Ok(mut acc) = self.spill_stats_acc.lock() {
            *acc = (0, 0);
        }
        let spill_stats = cleanup_spill_files(
            &self.dir,
            self.cfg.acp.spill_retention_hours.map(|h| h * 3_600_000),
            self.cfg.acp.spill_max_files,
            self.cfg.acp.spill_max_bytes,
            now,
        );
        let pinned = self.pinned_sessions();
        let ctx_stats = self
            .context_store
            .cleanup_context_dirs(now, &self.book.all(), &pinned);
        let tmp_stats = cleanup_tmp_files(
            &self.dir,
            self.cfg.acp.tmp_retention_minutes.map(|m| m * 60_000),
            now,
        );
        let task_stats = self.task_ledger.prune(
            self.cfg.acp.task_retention_days.map(|d| d * 86_400_000),
            self.cfg.acp.task_max_entries,
            now,
        );
        let mcp_rotated = rotate_file_if_needed(
            &self.dir.join("mcp.log"),
            self.cfg.acp.mcp_log_max_bytes,
            self.cfg.acp.mcp_log_keep,
        );

        if spill_stats.removed > 0
            || ctx_stats.orphans_removed > 0
            || ctx_stats.evicted > 0
            || tmp_stats.removed > 0
            || task_stats.removed > 0
            || mcp_rotated
        {
            self.logger.record(json!({
                "rid": "-",
                "how": "temp_cleaned",
                "status": 0,
                "spill": spill_stats.removed,
                "spill_bytes": spill_stats.bytes,
                "context_orphans": ctx_stats.orphans_removed,
                "context_evicted": ctx_stats.evicted,
                "context_bytes": ctx_stats.bytes,
                "tmp": tmp_stats.removed,
                "tasks": task_stats.removed,
                "mcp_log_rotated": mcp_rotated,
            }));
        }

        let live = self
            .mcp_pool
            .as_ref()
            .map(|p| p.get_health_stats().live_count)
            .unwrap_or(0);
        let at_iso = Utc
            .timestamp_millis_opt(now)
            .single()
            .map(|dt| dt.to_rfc3339())
            .unwrap_or_default();
        let summary = json!({
            "at": at_iso,
            "live": live,
            "archived": archived,
            "kept": kept,
            "temp": {
                "spillRemoved": spill_stats.removed,
                "spillBytesFreed": spill_stats.bytes,
                "contextOrphansRemoved": ctx_stats.orphans_removed,
                "contextEvicted": ctx_stats.evicted,
                "contextBytesFreed": ctx_stats.bytes,
                "tmpRemoved": tmp_stats.removed,
                "tasksPruned": task_stats.removed,
                "mcpLogRotated": mcp_rotated,
            }
        });
        if let Ok(mut ls) = self.last_sweep.lock() {
            *ls = Some(summary.clone());
        }
        Some(summary)
    }

    pub async fn shutdown(&self, signal_name: &str) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        let turns: Vec<Arc<ActiveTurn>> = self
            .active_turns
            .lock()
            .map(|g| g.values().cloned().collect())
            .unwrap_or_default();

        let mut checkpoints = 0usize;
        let mut sids_to_cancel = Vec::new();
        for t in &turns {
            let mut inner = t.inner.lock().unwrap();
            if !inner.session_id.is_empty()
                && inner.sent
                && !inner.finished
                && !inner.superseded
                && !inner.mcp_orphaned
                && let Some(cp) = &inner.checkpoint
                && cp.turn_items > 0
            {
                let existing = self
                    .book
                    .all()
                    .into_iter()
                    .find(|b| b.session_id == inner.session_id);
                let skip = existing.is_some_and(|ex| {
                    if ex.v == Some(2) {
                        ex.turn_items.unwrap_or(0) >= cp.turn_items
                    } else {
                        ex.items >= cp.items
                    }
                });
                if !skip {
                    if let Some(bsid) = &inner.branch_session_id
                        && bsid != &inner.session_id
                    {
                        self.context_store.delete_kept_reply(bsid);
                        self.book.drop_session(bsid);
                    }
                    self.book.put(BranchRecord {
                        session_id: inner.session_id.clone(),
                        items: cp.items,
                        turn_items: Some(cp.turn_items),
                        v: Some(2),
                        chain: cp.chain.clone(),
                        reply: String::new(),
                        usage: None,
                        model: inner.model.clone(),
                        backend: Some(inner.backend_id.clone()),
                        at: now_ms(),
                        instructions_fp: Some(inner.instructions_fp.clone()),
                        control_plane_fp: Some(inner.control_plane_fp.clone()),
                        opening: Some(inner.opening.clone()),
                        client_session_fp: (!inner.client_session_fp.is_empty())
                            .then(|| inner.client_session_fp.clone()),
                        kept: None,
                        deferred_notices: (!inner.deferred_notices.is_empty())
                            .then(|| inner.deferred_notices.clone()),
                        archived_at: None,
                    });
                    checkpoints += 1;
                }
            }
            inner.aborted = true;
            inner.shutting_down = true;
            t.aborted_flag.store(true, Ordering::Release);
            if let Some(s_arc) = inner.sink.take()
                && let Ok(mut s) = s_arc.lock()
            {
                s.finish_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "api_error",
                    "molten is restarting; retry the request",
                    vec![
                        ("retry-after".into(), "3".into()),
                        ("connection".into(), "close".into()),
                    ],
                );
            }
            if !inner.session_id.is_empty() {
                sids_to_cancel.push(inner.session_id.clone());
            }
        }

        self.logger.record(json!({
            "rid": "-",
            "how": "shutdown",
            "status": 0,
            "signal": signal_name,
            "active": turns.len(),
            "checkpoints": checkpoints,
        }));

        for sid in sids_to_cancel {
            if let Some(driver) = self.driver_for_session(&sid) {
                driver.cancel(&sid);
            }
        }
        if let Some(pool) = &self.mcp_pool {
            let _ =
                tokio::time::timeout(Duration::from_millis(500), pool.shutdown_all_pools()).await;
        }
        for slot in &self.backends {
            let _ = tokio::time::timeout(Duration::from_millis(500), slot.driver.shutdown()).await;
        }
    }

    pub fn capabilities(&self) -> CapabilitySnapshot {
        self.driver
            .as_ref()
            .map(|d| d.capabilities())
            .unwrap_or_else(|| self.cfg.default_capabilities())
    }

    pub fn get_health_state(&self) -> Value {
        let mode_str = self
            .driver
            .as_ref()
            .map(|d| d.display_name())
            .unwrap_or("gemini-api");
        let models_count = self.get_models().len();
        let cooling = if self.backends.is_empty() {
            self.is_cooling_down().is_some()
        } else {
            self.backends.iter().all(|b| b.is_cooling_down().is_some())
        };
        let backend_entries: Vec<Value> = self
            .backends
            .iter()
            .map(|b| {
                json!({
                    "id": b.id,
                    "driver": b.driver.display_name(),
                    "primary": b.is_primary,
                    "models": b.get_models().len(),
                    "cooling": b.is_cooling_down().is_some(),
                    "mcpOnly": b.mcp_only,
                    "capabilities": b.driver.capabilities(),
                })
            })
            .collect();
        let mut info = Map::new();
        info.insert("ok".into(), json!(true));
        info.insert("draining".into(), json!(self.is_shutting_down()));
        info.insert("mode".into(), json!(mode_str));
        info.insert("driver".into(), json!(self.cfg.upstream_kind().as_str()));
        info.insert("backends".into(), Value::Array(backend_entries));
        info.insert(
            "protocols".into(),
            json!(["openai-chat", "openai-responses", "anthropic-messages"]),
        );
        info.insert("models".into(), json!(models_count));
        info.insert("cooling".into(), json!(cooling));
        info.insert(
            "features".into(),
            serde_json::to_value(self.cfg.features).unwrap_or(Value::Null),
        );
        info.insert("executionPlanes".into(), self.execution_planes_health());
        info.insert("interceptors".into(), self.interceptors_health());

        if let Some(pool) = &self.mcp_pool {
            let ps = pool.get_health_stats();
            let busy = self.busy_sessions.lock().map(|b| b.len()).unwrap_or(0);
            let sweep = self.last_sweep.lock().ok().and_then(|s| s.clone());
            info.insert("branches".into(), json!(self.book.size()));
            info.insert("live".into(), json!(ps.live));
            info.insert("liveCount".into(), json!(ps.live_count));
            info.insert("busySessions".into(), json!(busy));
            info.insert("mcpActiveCallbacks".into(), json!(ps.mcp_active_callbacks));
            info.insert("mcpPools".into(), json!(ps.mcp_pools));
            info.insert("mcpSessions".into(), json!(ps.mcp_sessions));
            info.insert(
                "mcpCompactionTokens".into(),
                json!(ps.mcp_compaction_tokens),
            );
            info.insert("maxLiveMcpSessions".into(), json!(ps.max_live_mcp_sessions));
            info.insert("mcpReadyGate".into(), json!(ps.mcp_ready_gate));
            info.insert("sweep".into(), json!(sweep));
            info.insert("mcpOnly".into(), json!(self.cfg.acp.mcp_only));
        }
        Value::Object(info)
    }
}

impl TurnPoolHooks for TurnEngine {
    fn is_session_busy(&self, session_id: &str) -> bool {
        self.busy_sessions
            .lock()
            .map(|b| b.contains(session_id))
            .unwrap_or(false)
    }

    fn has_active_turn(&self, session_id: &str) -> bool {
        self.active_turns
            .lock()
            .map(|m| m.contains_key(session_id))
            .unwrap_or(false)
    }

    fn active_waiting_sessions(&self, candidates: &[String]) -> Vec<String> {
        let Ok(at) = self.active_turns.lock() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for sid in candidates {
            if let Some(t) = at.get(sid)
                && let Ok(i) = t.inner.lock()
                && !i.finished
                && !i.aborted
                && !i.superseded
                && !i.mcp_orphaned
            {
                out.push(sid.clone());
            }
        }
        out
    }

    fn enqueue_tool_call(&self, session_id: &str, call: Arc<ParkedMcpCall>) -> TurnEnqueueResult {
        let turn_opt = self
            .active_turns
            .lock()
            .ok()
            .and_then(|m| m.get(session_id).cloned());
        let Some(turn) = turn_opt else {
            return TurnEnqueueResult::Rejected {
                message: "no turn is waiting for a tool call on this session".to_string(),
            };
        };

        let mut should_orphan = false;
        let mut should_flush = false;
        let res = {
            let mut inner = turn.inner.lock().expect("turn mutex");
            if inner.finished {
                TurnEnqueueResult::Rejected {
                    message: "no turn is waiting for a tool call on this session".to_string(),
                }
            } else if inner.aborted || inner.superseded || inner.mcp_orphaned {
                TurnEnqueueResult::Rejected {
                    message: "turn was cancelled".to_string(),
                }
            } else if inner.interrupt.is_some() {
                TurnEnqueueResult::Rejected {
                    message: "turn interrupted by a new user message".to_string(),
                }
            } else if inner
                .suspended
                .as_ref()
                .is_some_and(|s| inner.sink.is_none() && s.calls.iter().all(|c| !c.is_live()))
            {
                should_orphan = true;
                TurnEnqueueResult::Rejected {
                    message: "turn was cancelled".to_string(),
                }
            } else {
                let round = inner.rounds;
                inner.pending.push(call);
                should_flush = inner.sink.is_some() && inner.suspended.is_none();
                TurnEnqueueResult::Accepted { round }
            }
        };

        if should_orphan {
            self.orphan_suspended_turn(&turn);
        } else if should_flush && let Some(engine_arc) = self.self_weak.upgrade() {
            engine_arc.schedule_window_flush(&turn);
        }
        res
    }

    fn cancel_tool_call(&self, session_id: &str, mcp_request_id: &str) -> bool {
        let turn_opt = self
            .active_turns
            .lock()
            .ok()
            .and_then(|m| m.get(session_id).cloned());
        let Some(turn) = turn_opt else {
            return false;
        };
        let mut matched_calls = Vec::new();
        let mut check_orphan = false;
        {
            let mut inner = turn.inner.lock().expect("turn mutex");
            if inner.finished {
                return false;
            }
            for c in &inner.pending {
                if c.mcp_request_id.as_deref() == Some(mcp_request_id) {
                    c.mark_cancelled();
                    matched_calls.push(c.clone());
                }
            }
            if let Some(susp) = &inner.suspended {
                for c in &susp.calls {
                    if c.mcp_request_id.as_deref() == Some(mcp_request_id) {
                        c.mark_cancelled();
                        matched_calls.push(c.clone());
                    }
                }
            }
            if matched_calls.is_empty() {
                return false;
            }
            inner.pending.retain(|c| !c.is_cancelled());
            if inner.pending.is_empty()
                && let Some(wt) = inner.window_timer.take()
            {
                wt.abort();
                inner.window_deadline_ms = 0;
            }
            if let Some(susp) = &inner.suspended
                && inner.sink.is_none()
                && inner.interrupt.is_none()
                && !inner.aborted
                && !inner.superseded
                && !inner.mcp_orphaned
                && susp.calls.iter().all(|c| !c.is_live())
            {
                check_orphan = true;
            }
        }
        if let Some(pool) = &self.mcp_pool {
            for c in &matched_calls {
                pool.answer_call(c, "tool call cancelled by client", true, Vec::new());
            }
        }
        if check_orphan {
            self.orphan_suspended_turn(&turn);
        }
        true
    }

    fn on_call_disconnected(&self, session_id: &str, call: &Arc<ParkedMcpCall>) {
        let turn_opt = self
            .active_turns
            .lock()
            .ok()
            .and_then(|m| m.get(session_id).cloned());
        let Some(turn) = turn_opt else { return };
        let mut inner = turn.inner.lock().expect("turn mutex");
        inner
            .pending
            .retain(|c| !Arc::ptr_eq(c, call) && !c.is_cancelled());
        if inner.pending.is_empty()
            && let Some(wt) = inner.window_timer.take()
        {
            wt.abort();
            inner.window_deadline_ms = 0;
        }
    }

    fn close_driver_session(&self, session_id: String) {
        if let Some(driver) = self.driver_for_session(&session_id) {
            tokio::spawn(async move {
                driver.close_session(&session_id, 10_000).await;
            });
        }
    }
}

impl SessionRuntimeInspector for TurnEngine {
    fn live_sessions(&self) -> Vec<LiveSessionRuntimeInfo> {
        let mut out: Vec<LiveSessionRuntimeInfo> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        let active: Vec<(String, String, Option<String>, bool)> = self
            .active_turns
            .lock()
            .map(|turns| {
                turns
                    .iter()
                    .filter_map(|(sid, turn)| {
                        let inner = turn.inner.lock().ok()?;
                        (!sid.is_empty()).then(|| {
                            (
                                sid.clone(),
                                inner.opening_summary.clone(),
                                (!inner.client_session_fp.is_empty())
                                    .then(|| inner.client_session_fp.clone()),
                                !inner.finished,
                            )
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let summaries: HashMap<String, String> = self
            .opening_summaries
            .lock()
            .map(|map| map.clone())
            .unwrap_or_default();
        let branch_fps: HashMap<String, String> = self
            .book
            .all()
            .into_iter()
            .filter_map(|branch| {
                branch
                    .client_session_fp
                    .filter(|fp| !fp.is_empty())
                    .map(|fp| (branch.session_id, fp))
            })
            .collect();
        let pool_sessions: Vec<String> = self
            .mcp_pool
            .as_ref()
            .map(|pool| pool.get_session_ids())
            .unwrap_or_default();
        let live_fp = |sid: &str| -> Option<String> {
            self.mcp_pool
                .as_ref()
                .and_then(|pool| pool.live_planes_fp(sid))
        };
        for (sid, summary, fp, in_flight) in active {
            seen.insert(sid.clone());
            out.push(LiveSessionRuntimeInfo {
                session_id: sid.clone(),
                opening_summary: if summary.is_empty() {
                    summaries.get(&sid).cloned().unwrap_or_default()
                } else {
                    summary
                },
                client_session_fp: fp.or_else(|| branch_fps.get(&sid).cloned()),
                in_flight,
                live_planes_fp: live_fp(&sid),
            });
        }
        for sid in pool_sessions {
            if !seen.insert(sid.clone()) {
                continue;
            }
            out.push(LiveSessionRuntimeInfo {
                session_id: sid.clone(),
                opening_summary: summaries.get(&sid).cloned().unwrap_or_default(),
                client_session_fp: branch_fps.get(&sid).cloned(),
                in_flight: false,
                live_planes_fp: live_fp(&sid),
            });
        }
        out.sort_by(|a, b| a.session_id.cmp(&b.session_id));
        out
    }

    fn activate_session(&self, session_id: &str) -> Result<SessionActivationOutcome, String> {
        self.activate_session(session_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn turn_sink_emits_transport_then_single_semantic_keepalive_across_protocols() {
        for (protocol, transport_needle, semantic_needle) in [
            (
                DownstreamProtocol::OpenAiChat,
                "\"delta\":{}",
                "\"reasoning_content\":\" \"",
            ),
            (
                DownstreamProtocol::AnthropicMessages,
                "event: ping\ndata: {\"type\":\"ping\"}",
                "\"thinking\":\" \"",
            ),
            (
                DownstreamProtocol::OpenAiResponses,
                "event: response.in_progress",
                "\"delta\":\" \"",
            ),
        ] {
            let (sink, head_rx) =
                TurnSink::new(protocol, true, "rid-ka".into(), 1, "deepseek-flash".into());
            spawn_sse_keepalive(
                &sink,
                Duration::from_millis(25),
                Duration::from_millis(55),
                None,
            );
            let outcome = tokio::time::timeout(Duration::from_secs(1), head_rx)
                .await
                .expect("head_rx timeout")
                .expect("head_rx closed");
            let HttpOutcome::Sse { mut rx } = outcome else {
                panic!("expected SSE outcome on idle keepalive");
            };

            let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("first keepalive timeout")
                .expect("sse channel closed");
            assert!(
                first.contains(transport_needle),
                "protocol={protocol:?} first={first:?}"
            );
            assert!(
                !first.contains(semantic_needle),
                "protocol={protocol:?} unexpected early semantic={first:?}"
            );

            let mut saw_semantic = false;
            let mut transport_after_semantic = false;
            for _ in 0..5 {
                let chunk = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                    .await
                    .expect("subsequent keepalive timeout")
                    .expect("sse channel closed");
                if chunk.contains(semantic_needle) {
                    assert!(
                        !saw_semantic,
                        "protocol={protocol:?} emitted duplicate semantic keepalive: {chunk:?}"
                    );
                    saw_semantic = true;
                } else if saw_semantic && chunk.contains(transport_needle) {
                    transport_after_semantic = true;
                    break;
                }
            }
            assert!(
                saw_semantic,
                "protocol={protocol:?} never emitted semantic keepalive"
            );
            assert!(
                transport_after_semantic,
                "protocol={protocol:?} did not revert to transport keepalive"
            );

            if let Ok(mut s) = sink.lock() {
                s.send_reasoning("real thought");
                s.send_text("final answer");
                s.finish_reply("final answer", "", Some("real thought"), &json!({}));
            }
            let mut rest = String::new();
            while let Ok(Some(c)) =
                tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
            {
                rest.push_str(&c);
            }
            assert!(
                rest.contains("real thought"),
                "protocol={protocol:?} rest={rest:?}"
            );
            assert!(
                rest.contains("final answer"),
                "protocol={protocol:?} rest={rest:?}"
            );
        }
    }

    #[tokio::test]
    async fn turn_sink_skips_semantic_keepalive_when_real_payload_arrives_first() {
        let (sink, head_rx) = TurnSink::new(
            DownstreamProtocol::OpenAiChat,
            true,
            "rid-real".into(),
            1,
            "deepseek-flash".into(),
        );
        spawn_sse_keepalive(
            &sink,
            Duration::from_millis(25),
            Duration::from_millis(60),
            None,
        );
        if let Ok(mut s) = sink.lock() {
            s.send_reasoning("real-first");
        }
        let HttpOutcome::Sse { mut rx } = head_rx.await.expect("head_rx") else {
            panic!("expected SSE");
        };
        let first = rx.recv().await.expect("first chunk");
        assert!(first.contains("\"reasoning_content\":\"real-first\""));

        for _ in 0..3 {
            let ka = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("keepalive timeout")
                .expect("sse closed");
            assert!(
                ka.contains("\"delta\":{}"),
                "expected empty transport keepalive, got {ka:?}"
            );
            assert!(
                !ka.contains("\"reasoning_content\":\" \""),
                "unexpected synthetic semantic keepalive after real payload: {ka:?}"
            );
        }
        if let Ok(mut s) = sink.lock() {
            s.finish_reply("done", "done", None, &json!({}));
        }
    }

    #[tokio::test]
    async fn turn_sink_keepalive_signals_abort_on_downstream_disconnect() {
        let (sink, head_rx) = TurnSink::new(
            DownstreamProtocol::OpenAiChat,
            true,
            "rid-disc".into(),
            1,
            "deepseek-flash".into(),
        );
        let client_abort = ClientAbort::new();
        spawn_sse_keepalive(
            &sink,
            Duration::from_millis(20),
            Duration::from_millis(40),
            Some(KeepaliveAbort::Client(client_abort.clone())),
        );
        let HttpOutcome::Sse { rx } = tokio::time::timeout(Duration::from_secs(1), head_rx)
            .await
            .expect("head_rx timeout")
            .expect("head_rx closed")
        else {
            panic!("expected SSE");
        };
        drop(rx);
        tokio::time::timeout(Duration::from_secs(1), client_abort.notify.notified())
            .await
            .expect("client_abort was not notified after SSE receiver drop");
        assert!(client_abort.is_aborted());
    }

    #[tokio::test]
    async fn turn_sink_finish_error_after_sse_open_emits_protocol_error_frames() {
        for (protocol, expected) in [
            (DownstreamProtocol::OpenAiChat, "data: [DONE]"),
            (
                DownstreamProtocol::AnthropicMessages,
                "event: error\ndata: {\"error\":",
            ),
            (
                DownstreamProtocol::OpenAiResponses,
                "event: error\ndata: {\"code\":\"api_error\"",
            ),
        ] {
            let (sink, head_rx) =
                TurnSink::new(protocol, true, "rid-err".into(), 1, "deepseek-flash".into());
            if let Ok(mut s) = sink.lock() {
                let _ = s.send_keepalive_if_idle(Duration::ZERO, Duration::from_secs(60));
                s.finish_error(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    "upstream died",
                    Vec::new(),
                );
            }
            let HttpOutcome::Sse { mut rx } = head_rx.await.expect("head_rx") else {
                panic!("expected SSE");
            };
            let mut out = String::new();
            while let Some(c) = rx.recv().await {
                out.push_str(&c);
            }
            assert!(
                out.contains("upstream died"),
                "protocol={protocol:?} out={out:?}"
            );
            assert!(out.contains(expected), "protocol={protocol:?} out={out:?}");
        }
    }

    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;

    use molten_core::history::PromptBlock;
    use molten_drivers::{OpenedSession, UpdateCallback};
    use molten_mcp::fabric::ExecutionFabricRegistry;
    use molten_mcp::pool::McpPoolManagerConfig;
    use tempfile::TempDir;

    struct MockDriver {
        session_ids: Mutex<VecDeque<String>>,
        next_seq: AtomicU64,
        new_session_mcp_servers: Mutex<Vec<Vec<Value>>>,
        load_session_calls: Mutex<Vec<(String, Vec<Value>)>>,
        prompt_sessions: Mutex<Vec<String>>,
        closed_sessions: Mutex<Vec<String>>,
    }

    impl MockDriver {
        fn with_session_ids(ids: &[&str]) -> Arc<Self> {
            Arc::new(Self {
                session_ids: Mutex::new(ids.iter().map(|s| (*s).to_string()).collect()),
                next_seq: AtomicU64::new(1),
                new_session_mcp_servers: Mutex::new(Vec::new()),
                load_session_calls: Mutex::new(Vec::new()),
                prompt_sessions: Mutex::new(Vec::new()),
                closed_sessions: Mutex::new(Vec::new()),
            })
        }

        fn new_session_count(&self) -> usize {
            self.new_session_mcp_servers.lock().unwrap().len()
        }

        fn load_session_count(&self) -> usize {
            self.load_session_calls.lock().unwrap().len()
        }

        fn new_session_server_names(&self) -> Vec<Vec<String>> {
            self.new_session_mcp_servers
                .lock()
                .unwrap()
                .iter()
                .map(|servers| {
                    servers
                        .iter()
                        .filter_map(|s| s.get("name").and_then(Value::as_str).map(str::to_string))
                        .collect()
                })
                .collect()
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

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                self.new_session_mcp_servers
                    .lock()
                    .unwrap()
                    .push(opts.mcp_servers);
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
            opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            Box::pin(async move {
                self.load_session_calls
                    .lock()
                    .unwrap()
                    .push((sid.clone(), opts.mcp_servers));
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
            session_id: &'life1 str,
            _timeout_ms: u64,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            Box::pin(async move {
                self.closed_sessions.lock().unwrap().push(sid);
            })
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

    fn plane_spec(id: &str) -> ExecutionPlaneSpec {
        ExecutionPlaneSpec {
            id: id.to_string(),
            description: format!("plane {id}"),
            params: Map::new(),
            inject_plane_key: true,
        }
    }

    fn test_header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    struct TestHarness {
        _tmp: TempDir,
        driver: Arc<MockDriver>,
        mcp_pool: Arc<McpPoolManager>,
        fabric: Arc<ExecutionFabricRegistry>,
        engine: Arc<TurnEngine>,
    }

    fn make_test_harness(mut cfg: MoltenConfig, session_ids: &[&str]) -> TestHarness {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        cfg.features.multi_plane = false;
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
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        mcp_pool.set_execution_fabric(fabric.clone());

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
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir.clone(),
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool.clone()),
            trace_recorder,
            logger,
        );
        let bindings = Arc::new(SessionPlaneBindings::new(&dir));
        engine.set_plane_bindings(bindings);

        TestHarness {
            _tmp: tmp,
            driver,
            mcp_pool,
            fabric,
            engine,
        }
    }

    async fn send_chat(
        engine: &Arc<TurnEngine>,
        headers: BTreeMap<String, String>,
        messages: Vec<Value>,
        stream: bool,
        rid: &str,
    ) -> (StatusCode, Value, Vec<(String, String)>) {
        let body = json!({
            "model": "mock-model",
            "stream": stream,
            "messages": messages,
        });
        let (outcome, resp_headers) = engine
            .handle_inference_request_with_headers(
                DownstreamProtocol::OpenAiChat,
                "POST",
                "/v1/chat/completions",
                headers,
                body,
                rid.to_string(),
                ClientAbort::new(),
            )
            .await;
        match outcome {
            HttpOutcome::Json {
                status,
                headers: _,
                body,
            } => (status, body, resp_headers),
            HttpOutcome::Sse { mut rx } => {
                let mut chunks = String::new();
                while let Some(c) = rx.recv().await {
                    chunks.push_str(&c);
                }
                (StatusCode::OK, json!({ "sse": chunks }), resp_headers)
            }
        }
    }

    #[tokio::test]
    async fn wo_03_4_workspace_extraction_persistence_and_longest_prefix_routing() {
        let mut cfg = MoltenConfig {
            execution_planes: vec![
                plane_spec("ws_root"),
                plane_spec("ws_alpha"),
                plane_spec("ws_beta"),
                plane_spec("ws_header"),
            ],
            ..Default::default()
        };
        cfg.workspace_planes
            .insert("/srv/proj".to_string(), "ws_root".to_string());
        cfg.workspace_planes
            .insert("/srv/proj/alpha".to_string(), "ws_alpha".to_string());
        cfg.workspace_planes
            .insert("/srv/proj/beta".to_string(), "ws_beta".to_string());
        cfg.workspace_planes
            .insert("/srv/proj/alpha/deep".to_string(), "ws_header".to_string());

        let h = make_test_harness(cfg, &["sess-env", "sess-cwd", "sess-hdr"]);

        // 1. Primary working directory inside <system-reminder> # Environment
        let (status, _, headers) = send_chat(
            &h.engine,
            BTreeMap::new(),
            vec![json!({
                "role": "user",
                "content": "<system-reminder>\n# Environment\n- Primary working directory: /srv/proj/alpha/sub/\n</system-reminder>\nhello env"
            })],
            false,
            "rid-ws-1",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            test_header(&headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("ws_alpha")
        );
        assert_eq!(
            h.engine.book.session_workspace("sess-env").as_deref(),
            Some("/srv/proj/alpha/sub")
        );
        assert_eq!(
            h.mcp_pool.session_target_plane("sess-env").map(|p| p.id),
            Some("ws_alpha".to_string())
        );

        // 2. <cwd>...</cwd> extraction
        let (status, _, headers) = send_chat(
            &h.engine,
            BTreeMap::new(),
            vec![json!({
                "role": "user",
                "content": "<environment_context>\n<cwd>/srv/proj/beta//work/</cwd>\n</environment_context>\nhello cwd"
            })],
            false,
            "rid-ws-2",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            test_header(&headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("ws_beta")
        );
        assert_eq!(
            h.engine.book.session_workspace("sess-cwd").as_deref(),
            Some("/srv/proj/beta/work")
        );

        // 3. x-molten-workspace header overrides message workspace and matches longest prefix
        let mut req_headers = BTreeMap::new();
        req_headers.insert(
            MOLTEN_WORKSPACE_HEADER.to_string(),
            "/srv/proj/alpha/deep/".to_string(),
        );
        let (status, _, headers) = send_chat(
            &h.engine,
            req_headers,
            vec![json!({
                "role": "user",
                "content": "<system-reminder>\n# Environment\n- Primary working directory: /srv/proj/beta\n</system-reminder>\nhello header"
            })],
            false,
            "rid-ws-3",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            test_header(&headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("ws_header")
        );
        assert_eq!(
            h.engine.book.session_workspace("sess-hdr").as_deref(),
            Some("/srv/proj/alpha/deep")
        );
    }

    #[tokio::test]
    async fn wo_03_4_hot_session_plane_switch_zero_load_session_and_single_local_mcp() {
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("ws_alpha"), plane_spec("gpu_beta")],
            ..Default::default()
        };
        cfg.workspace_planes
            .insert("/srv/proj/alpha".to_string(), "ws_alpha".to_string());

        let h = make_test_harness(cfg, &["sess-hot-1"]);
        let msg1 = json!({
            "role": "user",
            "content": "<system-reminder>\n# Environment\n- Primary working directory: /srv/proj/alpha\n</system-reminder>\nturn one"
        });

        let (status1, _, headers1) = send_chat(
            &h.engine,
            BTreeMap::new(),
            vec![msg1.clone()],
            false,
            "rid-hot-1",
        )
        .await;
        assert_eq!(status1, StatusCode::OK);
        assert_eq!(
            test_header(&headers1, MOLTEN_SESSION_HEADER),
            Some("sess-hot-1")
        );
        assert_eq!(
            test_header(&headers1, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("ws_alpha")
        );
        assert_eq!(h.driver.new_session_count(), 1);
        assert_eq!(h.driver.load_session_count(), 0);
        assert_eq!(
            h.driver.new_session_server_names(),
            vec![vec!["local_mcp".to_string()]]
        );

        // Rebind live session explicitly from ws_alpha to gpu_beta mid-flight
        let gpu_spec = plane_spec("gpu_beta");
        h.engine
            .plane_bindings()
            .set_session_binding("sess-hot-1", std::slice::from_ref(&gpu_spec))
            .expect("set session binding");
        let _ =
            h.engine
                .book
                .set_plane_binding("sess-hot-1", None, std::slice::from_ref(&gpu_spec));

        // Second turn (streaming SSE) continues the same hot session with 0 load_session calls
        let (status2, _, headers2) = send_chat(
            &h.engine,
            BTreeMap::new(),
            vec![
                msg1,
                json!({ "role": "assistant", "content": "ok:sess-hot-1" }),
                json!({ "role": "user", "content": "turn two on gpu" }),
            ],
            true,
            "rid-hot-2",
        )
        .await;
        assert_eq!(status2, StatusCode::OK);
        assert_eq!(
            test_header(&headers2, MOLTEN_SESSION_HEADER),
            Some("sess-hot-1")
        );
        assert_eq!(
            test_header(&headers2, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("gpu_beta")
        );
        assert_eq!(h.driver.new_session_count(), 1);
        assert_eq!(h.driver.load_session_count(), 0);
        assert_eq!(
            h.mcp_pool.session_target_plane("sess-hot-1").map(|p| p.id),
            Some("gpu_beta".to_string())
        );
    }

    #[tokio::test]
    async fn wo_03_4_workspace_binding_not_frozen_as_session_override() {
        let mut cfg = MoltenConfig {
            execution_planes: vec![
                plane_spec("ws_alpha"),
                plane_spec("gpu_beta"),
                plane_spec("local"),
            ],
            ..Default::default()
        };
        cfg.workspace_planes
            .insert("/srv/proj/alpha".to_string(), "ws_alpha".to_string());

        let h = make_test_harness(cfg, &["sess-ws-follow"]);
        let msg1 = json!({
            "role": "user",
            "content": "<system-reminder>\n# Environment\n- Primary working directory: /srv/proj/alpha\n</system-reminder>\nfirst"
        });
        let (status1, _, headers1) = send_chat(
            &h.engine,
            BTreeMap::new(),
            vec![msg1.clone()],
            false,
            "rid-f-1",
        )
        .await;
        assert_eq!(status1, StatusCode::OK);
        assert_eq!(
            test_header(&headers1, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("ws_alpha")
        );
        // Workspace hit must NOT freeze a session-level binding
        assert!(h.engine.book.plane_binding("sess-ws-follow").is_none());
        assert!(
            h.engine
                .plane_bindings()
                .session_binding("sess-ws-follow")
                .is_none()
        );

        // Update workspace binding dynamically -> next turn follows gpu_beta automatically
        h.engine
            .plane_bindings()
            .set_workspace_binding("/srv/proj/alpha", "gpu_beta")
            .expect("update workspace binding");
        let (status2, _, headers2) = send_chat(
            &h.engine,
            BTreeMap::new(),
            vec![
                msg1.clone(),
                json!({ "role": "assistant", "content": "ok:sess-ws-follow" }),
                json!({ "role": "user", "content": "second" }),
            ],
            false,
            "rid-f-2",
        )
        .await;
        assert_eq!(status2, StatusCode::OK);
        assert_eq!(
            test_header(&headers2, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("gpu_beta")
        );
        assert_eq!(h.driver.load_session_count(), 0);
        assert!(h.engine.book.plane_binding("sess-ws-follow").is_none());
        assert!(
            h.engine
                .plane_bindings()
                .session_binding("sess-ws-follow")
                .is_none()
        );

        // Clear workspace binding in bindings + re-test with global default on a fresh workspace
        let _ = h.engine.plane_bindings().set_default_plane(Some("local"));
        let mut req_headers = BTreeMap::new();
        req_headers.insert(
            MOLTEN_WORKSPACE_HEADER.to_string(),
            "/srv/other".to_string(),
        );
        let (status3, _, headers3) = send_chat(
            &h.engine,
            req_headers,
            vec![
                msg1,
                json!({ "role": "assistant", "content": "ok:sess-ws-follow" }),
                json!({ "role": "user", "content": "second" }),
                json!({ "role": "assistant", "content": "ok:sess-ws-follow" }),
                json!({ "role": "user", "content": "third" }),
            ],
            false,
            "rid-f-3",
        )
        .await;
        assert_eq!(status3, StatusCode::OK);
        assert_eq!(
            test_header(&headers3, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("local")
        );
        assert_eq!(h.driver.load_session_count(), 0);
        assert!(h.engine.book.plane_binding("sess-ws-follow").is_none());
    }

    #[tokio::test]
    async fn wo_03_4_session_selector_latest_prefix_ambiguous_not_found_and_busy() {
        let h = make_test_harness(
            MoltenConfig::default(),
            &["sess-shared-alpha", "sess-shared-beta"],
        );

        // Seed two sessions
        let (s1, _, _) = send_chat(
            &h.engine,
            BTreeMap::new(),
            vec![json!({ "role": "user", "content": "alpha start" })],
            false,
            "rid-sel-1",
        )
        .await;
        assert_eq!(s1, StatusCode::OK);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let (s2, _, _) = send_chat(
            &h.engine,
            BTreeMap::new(),
            vec![json!({ "role": "user", "content": "beta start" })],
            false,
            "rid-sel-2",
        )
        .await;
        assert_eq!(s2, StatusCode::OK);

        // 1. "latest" resolves to sess-shared-beta
        let mut latest_hdr = BTreeMap::new();
        latest_hdr.insert(MOLTEN_SESSION_HEADER.to_string(), "latest".to_string());
        let (st, _, resp_hdr) = send_chat(
            &h.engine,
            latest_hdr,
            vec![json!({ "role": "user", "content": "continue latest" })],
            false,
            "rid-sel-latest",
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            test_header(&resp_hdr, MOLTEN_SESSION_HEADER),
            Some("sess-shared-beta")
        );

        // 2. Unique short prefix resolves to sess-shared-alpha
        let mut uniq_hdr = BTreeMap::new();
        uniq_hdr.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-shared-a".to_string(),
        );
        let (st, _, resp_hdr) = send_chat(
            &h.engine,
            uniq_hdr,
            vec![json!({ "role": "user", "content": "continue alpha" })],
            false,
            "rid-sel-uniq",
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            test_header(&resp_hdr, MOLTEN_SESSION_HEADER),
            Some("sess-shared-alpha")
        );

        // 3. Ambiguous prefix returns 400 listing prefix and candidates
        let mut amb_hdr = BTreeMap::new();
        amb_hdr.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-shared-".to_string(),
        );
        let (st, body, _) = send_chat(
            &h.engine,
            amb_hdr,
            vec![json!({ "role": "user", "content": "ambiguous" })],
            false,
            "rid-sel-amb",
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        let err_msg = body["error"]["message"].as_str().unwrap_or("");
        assert!(err_msg.contains("sess-shared-"), "body={body}");
        assert!(err_msg.contains("sess-shared-alpha"), "body={body}");
        assert!(err_msg.contains("sess-shared-beta"), "body={body}");

        // 4. Unknown selector returns 404
        let mut miss_hdr = BTreeMap::new();
        miss_hdr.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-unknown".to_string(),
        );
        let (st, _, _) = send_chat(
            &h.engine,
            miss_hdr,
            vec![json!({ "role": "user", "content": "missing" })],
            false,
            "rid-sel-miss",
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);

        // 5. Busy session returns 409 session_busy
        h.engine
            .busy_sessions
            .lock()
            .unwrap()
            .insert("sess-shared-alpha".to_string());
        let mut busy_hdr = BTreeMap::new();
        busy_hdr.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "sess-shared-a".to_string(),
        );
        let (st, body, _) = send_chat(
            &h.engine,
            busy_hdr,
            vec![json!({ "role": "user", "content": "busy" })],
            false,
            "rid-sel-busy",
        )
        .await;
        assert_eq!(st, StatusCode::CONFLICT);
        assert_eq!(body["error"]["code"].as_str(), Some("session_busy"));
        assert_eq!(h.driver.prompt_sessions().len(), 4);
    }

    #[tokio::test]
    async fn wo_03_4_dynamic_fabric_worker_header_and_delete_session_runtime() {
        let h = make_test_harness(MoltenConfig::default(), &["sess-dyn-1"]);
        h.fabric
            .register_worker("remote_gpu", "worker-1", Vec::new())
            .expect("register worker");

        // Dynamic fabric worker plane is accepted by x-molten-planes even without static template
        let mut hdr = BTreeMap::new();
        hdr.insert(MOLTEN_PLANES_HEADER.to_string(), "remote_gpu".to_string());
        let (st, _, resp_hdr) = send_chat(
            &h.engine,
            hdr,
            vec![json!({ "role": "user", "content": "run remote" })],
            false,
            "rid-dyn-1",
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            test_header(&resp_hdr, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("remote_gpu")
        );
        // Header override must not freeze a permanent session binding
        assert!(h.engine.book.plane_binding("sess-dyn-1").is_none());

        // Unknown header plane still returns 400 when multi_plane is false
        let mut bad_hdr = BTreeMap::new();
        bad_hdr.insert(MOLTEN_PLANES_HEADER.to_string(), "ghost_plane".to_string());
        let (st, _, _) = send_chat(
            &h.engine,
            bad_hdr,
            vec![json!({ "role": "user", "content": "bad plane" })],
            false,
            "rid-dyn-bad",
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);

        // delete_session_runtime releases live session and clears all runtime maps
        assert!(h.mcp_pool.is_session_live("sess-dyn-1"));
        h.engine
            .busy_sessions
            .lock()
            .unwrap()
            .insert("sess-dyn-1".to_string());
        h.engine
            .busy_owners
            .lock()
            .unwrap()
            .insert("sess-dyn-1".to_string(), "cfp-1".to_string());
        h.engine
            .trace_chains
            .lock()
            .unwrap()
            .insert("sess-dyn-1".to_string(), vec!["h1".to_string()]);

        h.engine.delete_session_runtime("sess-dyn-1");
        assert!(!h.mcp_pool.is_session_live("sess-dyn-1"));
        assert!(
            !h.engine
                .busy_sessions
                .lock()
                .unwrap()
                .contains("sess-dyn-1")
        );
        assert!(
            !h.engine
                .busy_owners
                .lock()
                .unwrap()
                .contains_key("sess-dyn-1")
        );
        assert!(
            !h.engine
                .opening_summaries
                .lock()
                .unwrap()
                .contains_key("sess-dyn-1")
        );
        assert!(
            !h.engine
                .session_backends
                .lock()
                .unwrap()
                .contains_key("sess-dyn-1")
        );
        assert!(
            !h.engine
                .trace_chains
                .lock()
                .unwrap()
                .contains_key("sess-dyn-1")
        );
        assert!(
            !h.engine
                .active_turns
                .lock()
                .unwrap()
                .contains_key("sess-dyn-1")
        );
    }

    fn wo_03_2_box_plane() -> ExecutionPlaneSpec {
        let mut params = Map::new();
        params.insert("workdir".to_string(), json!("/srv/box"));
        ExecutionPlaneSpec {
            id: "c_box".to_string(),
            description: "separated box plane".to_string(),
            params,
            inject_plane_key: true,
        }
        .with_disabled_client_tools(vec!["CustomExec".to_string()])
    }

    fn wo_03_2_tool_body(messages: Vec<Value>) -> Value {
        json!({
            "model": "mock-model",
            "stream": false,
            "messages": messages,
            "tools": [
                {"type": "function", "function": {"name": "Read", "parameters": {"type": "object", "properties": {}}}},
                {"type": "function", "function": {"name": "Bash", "parameters": {"type": "object", "properties": {}}}},
                {"type": "function", "function": {"name": "CustomExec", "parameters": {"type": "object", "properties": {}}}},
                {"type": "function", "function": {"name": "mcp__local_mcp__mcp_list", "parameters": {"type": "object", "properties": {}}}},
                {"type": "function", "function": {"name": "mcp_call", "parameters": {"type": "object", "properties": {}}}}
            ]
        })
    }

    async fn wo_03_2_send_chat_with_body(
        engine: &Arc<TurnEngine>,
        headers: BTreeMap<String, String>,
        body: Value,
        client_abort: Arc<ClientAbort>,
        rid: &str,
    ) -> (StatusCode, Value, Vec<(String, String)>) {
        let (outcome, resp_headers) = engine
            .handle_inference_request_with_headers(
                DownstreamProtocol::OpenAiChat,
                "POST",
                "/v1/chat/completions",
                headers,
                body,
                rid.to_string(),
                client_abort,
            )
            .await;
        match outcome {
            HttpOutcome::Json { status, body, .. } => (status, body, resp_headers),
            HttpOutcome::Sse { mut rx } => {
                let mut chunks = String::new();
                while let Some(c) = rx.recv().await {
                    chunks.push_str(&c);
                }
                (StatusCode::OK, json!({ "sse": chunks }), resp_headers)
            }
        }
    }

    fn make_wo_03_2_engine(
        mut cfg: MoltenConfig,
        driver: Arc<dyn ReasoningDriver>,
    ) -> (TempDir, Arc<TurnEngine>, Arc<McpPoolManager>) {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        cfg.features.multi_plane = false;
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
        mcp_pool.set_execution_fabric(Arc::new(ExecutionFabricRegistry::new()));

        let slot =
            BackendSlot::from_named_driver("acp", &cfg, &dir, driver, true, Vec::new(), None, None);
        slot.set_models(vec![ModelEntry {
            id: "mock-model".to_string(),
            name: "Mock Model".to_string(),
        }]);
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir.clone(),
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool.clone()),
            trace_recorder,
            logger,
        );
        engine.set_plane_bindings(Arc::new(SessionPlaneBindings::new(&dir)));
        (tmp, engine, mcp_pool)
    }

    struct HandshakeProbeDriver {
        session_id: String,
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
        captured_servers: Mutex<Vec<Vec<Value>>>,
    }

    impl HandshakeProbeDriver {
        fn new(session_id: &str) -> Arc<Self> {
            Arc::new(Self {
                session_id: session_id.to_string(),
                started: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
                captured_servers: Mutex::new(Vec::new()),
            })
        }
    }

    impl ReasoningDriver for HandshakeProbeDriver {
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

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                self.captured_servers.lock().unwrap().push(opts.mcp_servers);
                self.started.notify_one();
                self.release.notified().await;
                Ok(OpenedSession {
                    session_id: self.session_id.clone(),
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
                Ok(OpenedSession {
                    session_id: sid,
                    models: Vec::new(),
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
            _session_id: &'life1 str,
            _blocks: Vec<PromptBlock>,
            _timeout_ms: u64,
            _on_update: UpdateCallback,
        ) -> Pin<Box<dyn Future<Output = Result<PromptOutcome, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                Ok(PromptOutcome {
                    response: "probe-answer".to_string(),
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

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Wo032BlockedOutcome {
        ClientGone,
        Cancelled,
    }

    struct ScriptedDriver {
        session_ids: Mutex<VecDeque<String>>,
        next_seq: AtomicU64,
        prompt_calls: AtomicUsize,
        blocking_prompt_call: AtomicUsize,
        blocked_outcome: Mutex<Wo032BlockedOutcome>,
        fail_load_session: AtomicBool,
        cancel_notify: tokio::sync::Notify,
        started_tx: mpsc::UnboundedSender<usize>,
        prompt_sessions: Mutex<Vec<String>>,
        prompt_texts: Mutex<Vec<String>>,
        load_session_calls: Mutex<Vec<String>>,
        new_session_count: AtomicUsize,
        closed_sessions: Mutex<Vec<String>>,
        cleaned_sessions: Mutex<Vec<String>>,
    }

    impl ScriptedDriver {
        fn new(
            session_ids: &[&str],
            blocking_prompt_call: usize,
            fail_load_session: bool,
        ) -> (Arc<Self>, mpsc::UnboundedReceiver<usize>) {
            let (started_tx, started_rx) = mpsc::unbounded_channel();
            (
                Arc::new(Self {
                    session_ids: Mutex::new(session_ids.iter().map(|s| (*s).to_string()).collect()),
                    next_seq: AtomicU64::new(1),
                    prompt_calls: AtomicUsize::new(0),
                    blocking_prompt_call: AtomicUsize::new(blocking_prompt_call),
                    blocked_outcome: Mutex::new(Wo032BlockedOutcome::ClientGone),
                    fail_load_session: AtomicBool::new(fail_load_session),
                    cancel_notify: tokio::sync::Notify::new(),
                    started_tx,
                    prompt_sessions: Mutex::new(Vec::new()),
                    prompt_texts: Mutex::new(Vec::new()),
                    load_session_calls: Mutex::new(Vec::new()),
                    new_session_count: AtomicUsize::new(0),
                    closed_sessions: Mutex::new(Vec::new()),
                    cleaned_sessions: Mutex::new(Vec::new()),
                }),
                started_rx,
            )
        }

        fn set_blocked_outcome(&self, outcome: Wo032BlockedOutcome) {
            *self.blocked_outcome.lock().unwrap() = outcome;
        }
    }

    impl ReasoningDriver for ScriptedDriver {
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

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            _opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                self.new_session_count.fetch_add(1, Ordering::SeqCst);
                let sid = self
                    .session_ids
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| {
                        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
                        format!("sess-cold-{seq}")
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
                self.load_session_calls.lock().unwrap().push(sid.clone());
                if self.fail_load_session.load(Ordering::Acquire) {
                    return Err(DriverError::Rpc("session not found".to_string()));
                }
                Ok(OpenedSession {
                    session_id: sid,
                    models: Vec::new(),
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
            blocks: Vec<PromptBlock>,
            _timeout_ms: u64,
            _on_update: UpdateCallback,
        ) -> Pin<Box<dyn Future<Output = Result<PromptOutcome, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            let call_idx = self.prompt_calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.prompt_sessions.lock().unwrap().push(sid);
            let text = blocks
                .iter()
                .filter_map(|b| match b {
                    PromptBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            self.prompt_texts.lock().unwrap().push(text);
            let _ = self.started_tx.send(call_idx);
            Box::pin(async move {
                if self.blocking_prompt_call.load(Ordering::Acquire) == call_idx {
                    self.cancel_notify.notified().await;
                    return match *self.blocked_outcome.lock().unwrap() {
                        Wo032BlockedOutcome::ClientGone => Err(DriverError::ClientGone),
                        Wo032BlockedOutcome::Cancelled => Ok(PromptOutcome {
                            response: String::new(),
                            stop_reason: Some("cancelled".to_string()),
                            usage: None,
                            image_direct_supported: None,
                        }),
                    };
                }
                Ok(PromptOutcome {
                    response: format!("reply-{call_idx}"),
                    stop_reason: Some("end_turn".to_string()),
                    usage: None,
                    image_direct_supported: None,
                })
            })
        }

        fn cancel(&self, _session_id: &str) {
            self.cancel_notify.notify_one();
        }

        fn close_session<'life0, 'life1, 'async_trait>(
            &'life0 self,
            session_id: &'life1 str,
            _timeout_ms: u64,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            Box::pin(async move {
                self.closed_sessions.lock().unwrap().push(sid);
            })
        }

        fn clean_saved_session<'life0, 'life1, 'async_trait>(
            &'life0 self,
            session_id: &'life1 str,
        ) -> Pin<Box<dyn Future<Output = bool> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            Box::pin(async move {
                self.cleaned_sessions.lock().unwrap().push(sid);
                true
            })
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

    async fn wo_03_2_wait_until<F: Fn() -> bool>(check: F, label: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !check() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timeout waiting for {label}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn wo_03_2_seed_committed_session_state(
        engine: &Arc<TurnEngine>,
        session_id: &str,
    ) -> std::path::PathBuf {
        let bound = wo_03_2_box_plane().with_client_mcp(true);
        engine
            .book
            .set_plane_binding(session_id, None, std::slice::from_ref(&bound))
            .expect("book plane binding");
        engine
            .plane_bindings()
            .set_session_binding(session_id, std::slice::from_ref(&bound))
            .expect("ledger plane binding");
        assert!(
            engine
                .context_store
                .write_kept_reply(session_id, "kept-turn-1")
        );
        let ctx_dir = molten_core::context_store::context_dir_for(&engine.dir, session_id)
            .expect("context dir path");
        std::fs::create_dir_all(&ctx_dir).expect("create context dir");
        std::fs::write(ctx_dir.join("cb-keep.txt"), b"keep").expect("write context block");
        ctx_dir
    }

    async fn wo_03_2_run_disconnect_scenario(
        outcome: Wo032BlockedOutcome,
        session_id: &str,
        rid_prefix: &str,
    ) {
        let (driver, mut started_rx) = ScriptedDriver::new(&[session_id], 2, true);
        driver.set_blocked_outcome(outcome);
        let cfg = MoltenConfig {
            execution_planes: vec![wo_03_2_box_plane()],
            ..Default::default()
        };
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(cfg, driver.clone());

        let msg1 = json!({"role": "user", "content": "turn one history"});
        let (status, body, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({"model": "mock-model", "stream": false, "messages": [msg1.clone()]}),
            ClientAbort::new(),
            &format!("{rid_prefix}-1"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(started_rx.recv().await, Some(1));
        let committed = engine.book.all();
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].session_id, session_id);
        assert_eq!(committed[0].reply, "reply-1");
        assert_eq!(committed[0].turn_items, Some(1));

        let ctx_dir = wo_03_2_seed_committed_session_state(&engine, session_id);

        let client_abort = ClientAbort::new();
        let msg1_turn2 = msg1.clone();
        let turn2 = {
            let engine = engine.clone();
            let abort = client_abort.clone();
            let rid = format!("{rid_prefix}-2");
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": true,
                        "messages": [
                            msg1_turn2,
                            json!({"role": "assistant", "content": "reply-1"}),
                            json!({"role": "user", "content": "turn two interrupted"})
                        ]
                    }),
                    abort,
                    &rid,
                )
                .await
            })
        };
        assert_eq!(started_rx.recv().await, Some(2));
        client_abort.abort();
        let _ = tokio::time::timeout(Duration::from_secs(5), turn2)
            .await
            .expect("turn2 finished")
            .expect("turn2 join");

        wo_03_2_wait_until(
            || {
                driver
                    .cleaned_sessions
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s == session_id)
                    && !engine
                        .cleaning_sessions
                        .lock()
                        .unwrap()
                        .contains(session_id)
            },
            "dirty session close and clean",
        )
        .await;

        let preserved = engine.book.all();
        assert_eq!(preserved.len(), 1, "preserved={preserved:?}");
        assert_eq!(preserved[0].session_id, session_id);
        assert_eq!(preserved[0].reply, "reply-1");
        assert_eq!(preserved[0].turn_items, Some(1));
        assert!(!engine.book.session_transcript(session_id).is_empty());
        assert!(engine.book.plane_binding(session_id).is_some());
        assert!(
            engine
                .plane_bindings()
                .session_binding(session_id)
                .is_some()
        );
        assert_eq!(
            engine.context_store.read_kept_reply(session_id).as_deref(),
            Some("kept-turn-1")
        );
        assert!(ctx_dir.exists());
        assert!(!mcp_pool.is_session_live(session_id));
        assert!(
            !engine
                .session_backends
                .lock()
                .unwrap()
                .contains_key(session_id)
        );

        let (status3, body3, headers3) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    msg1,
                    json!({"role": "assistant", "content": "reply-1"}),
                    json!({"role": "user", "content": "turn three recovered"})
                ]
            }),
            ClientAbort::new(),
            &format!("{rid_prefix}-3"),
        )
        .await;
        assert_eq!(status3, StatusCode::OK, "body={body3}");
        assert_eq!(started_rx.recv().await, Some(3));
        let cold_sid = test_header(&headers3, MOLTEN_SESSION_HEADER).expect("cold session header");
        assert_ne!(cold_sid, session_id);
        assert_eq!(
            *driver.load_session_calls.lock().unwrap(),
            vec![session_id.to_string()]
        );
        assert_eq!(driver.new_session_count.load(Ordering::SeqCst), 2);
        assert_eq!(
            driver.prompt_sessions.lock().unwrap().last().cloned(),
            Some(cold_sid.to_string())
        );
        let prompt_text = driver
            .prompt_texts
            .lock()
            .unwrap()
            .last()
            .cloned()
            .unwrap_or_default();
        assert!(
            prompt_text.contains("turn one history"),
            "cold prompt missing first turn history: {prompt_text}"
        );
        assert!(
            prompt_text.contains("turn three recovered"),
            "cold prompt missing new user message: {prompt_text}"
        );
        let branches = engine.book.all();
        assert_eq!(branches.len(), 1, "branches={branches:?}");
        assert_eq!(branches[0].session_id, cold_sid);
        assert_eq!(branches[0].reply, "reply-3");
        let rebound = mcp_pool.session_target_plane(cold_sid).expect("cold plane");
        assert!(rebound.is_client_mcp());
        assert_eq!(rebound.id, "c_box");
        assert!(
            engine
                .book
                .plane_binding(cold_sid)
                .and_then(|record| record.execution_planes.first().cloned())
                .is_some_and(|spec| spec.is_client_mcp())
        );
    }

    #[tokio::test]
    async fn wo_03_2_stream_disconnect_keeps_committed_branch_and_cold_replays() {
        wo_03_2_run_disconnect_scenario(
            Wo032BlockedOutcome::ClientGone,
            "sess-gone",
            "rid-wo032-gone",
        )
        .await;
    }

    #[tokio::test]
    async fn wo_03_2_cancelled_turn_keeps_committed_branch_and_cold_replays() {
        wo_03_2_run_disconnect_scenario(
            Wo032BlockedOutcome::Cancelled,
            "sess-cancel",
            "rid-wo032-cancel",
        )
        .await;
    }

    #[tokio::test]
    async fn wo_03_2_open_stateful_session_prebinds_client_mcp_plane_for_handshake() {
        let cfg = MoltenConfig {
            execution_planes: vec![wo_03_2_box_plane()],
            ..Default::default()
        };
        let probe = HandshakeProbeDriver::new("sess-hs");
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(cfg, probe.clone());

        let mut headers = BTreeMap::new();
        headers.insert(MOLTEN_PLANES_HEADER.to_string(), "c_box".to_string());
        headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "true".to_string());
        let body = wo_03_2_tool_body(vec![json!({"role": "user", "content": "hello box"})]);
        let pending = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    headers,
                    body,
                    ClientAbort::new(),
                    "rid-wo032-hs",
                )
                .await
            })
        };
        probe.started.notified().await;
        let token = {
            let captured = probe.captured_servers.lock().unwrap();
            assert_eq!(captured.len(), 1);
            let server = &captured[0][0];
            assert_eq!(server["name"].as_str(), Some("local_mcp"));
            server["args"][2]
                .as_str()
                .expect("pool token arg")
                .to_string()
        };
        let (list_status, list_body) = mcp_pool
            .handle_mcp_request(&token, json!({"method": "tools/list"}))
            .await;
        assert_eq!(list_status, StatusCode::OK);
        let names: Vec<String> = list_body["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_string))
            .collect();
        assert!(
            !names
                .iter()
                .any(|name| name == "Read" || name == "Bash" || name == "CustomExec"),
            "handshake tools leaked local exec tools: {names:?}"
        );
        assert!(
            names.iter().any(|name| name == "mcp__local_mcp__mcp_list"),
            "handshake tools lost mcp__ tool: {names:?}"
        );
        assert!(
            names.iter().any(|name| name == "mcp_call"),
            "handshake tools lost mcp_call: {names:?}"
        );
        assert!(
            names.iter().any(|name| name == "harness_control_plane"),
            "handshake tools lost builtin control plane: {names:?}"
        );

        probe.release.notify_one();
        let (status, body, resp_headers) = pending.await.expect("handshake join");
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&resp_headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("c_box")
        );
        let target = mcp_pool
            .session_target_plane("sess-hs")
            .expect("session target plane");
        assert!(target.is_client_mcp());
        assert_eq!(target.params.get("workdir"), Some(&json!("/srv/box")));
        assert_eq!(
            target.disabled_client_tools(),
            vec!["CustomExec".to_string()]
        );
        let session_names: Vec<String> = mcp_pool
            .get_session_tools("sess-hs")
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_string))
            .collect();
        assert!(
            !session_names
                .iter()
                .any(|name| name == "Read" || name == "Bash" || name == "CustomExec"),
            "session tools leaked local exec tools: {session_names:?}"
        );
        assert!(
            session_names
                .iter()
                .any(|name| name == "mcp__local_mcp__mcp_list")
        );
        assert!(session_names.iter().any(|name| name == "mcp_call"));
    }

    #[tokio::test]
    async fn wo_03_2_client_mcp_flag_preserved_across_continuation_turns() {
        let cfg = MoltenConfig {
            execution_planes: vec![wo_03_2_box_plane()],
            ..Default::default()
        };
        let h = make_test_harness(cfg, &["sess-cmc", "sess-inline", "sess-ws"]);

        let msg1 = json!({"role": "user", "content": "turn one box"});
        let mut headers = BTreeMap::new();
        headers.insert(MOLTEN_PLANES_HEADER.to_string(), "c_box".to_string());
        headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "yes".to_string());
        let (status, body, resp_headers) = wo_03_2_send_chat_with_body(
            &h.engine,
            headers.clone(),
            wo_03_2_tool_body(vec![msg1.clone()]),
            ClientAbort::new(),
            "rid-wo032-cmc-1",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&resp_headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("c_box")
        );
        let target1 = h
            .mcp_pool
            .session_target_plane("sess-cmc")
            .expect("turn 1 plane");
        assert!(target1.is_client_mcp());
        assert_eq!(target1.params.get("workdir"), Some(&json!("/srv/box")));
        assert_eq!(
            target1.disabled_client_tools(),
            vec!["CustomExec".to_string()]
        );
        let names1: Vec<String> = h
            .mcp_pool
            .get_session_tools("sess-cmc")
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_string))
            .collect();
        assert!(
            !names1
                .iter()
                .any(|name| name == "Read" || name == "Bash" || name == "CustomExec"),
            "turn 1 leaked local exec tools: {names1:?}"
        );
        assert!(names1.iter().any(|name| name == "mcp__local_mcp__mcp_list"));
        assert!(names1.iter().any(|name| name == "mcp_call"));

        let (status, body, resp_headers) = wo_03_2_send_chat_with_body(
            &h.engine,
            headers,
            wo_03_2_tool_body(vec![
                msg1.clone(),
                json!({"role": "assistant", "content": "ok:sess-cmc"}),
                json!({"role": "user", "content": "turn two box"}),
            ]),
            ClientAbort::new(),
            "rid-wo032-cmc-2",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&resp_headers, MOLTEN_SESSION_HEADER),
            Some("sess-cmc")
        );
        assert_eq!(
            test_header(&resp_headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("c_box")
        );
        assert_eq!(h.driver.load_session_count(), 0);
        let target2 = h
            .mcp_pool
            .session_target_plane("sess-cmc")
            .expect("turn 2 plane");
        assert!(target2.is_client_mcp());
        assert_eq!(target2.params.get("workdir"), Some(&json!("/srv/box")));
        assert_eq!(
            target2.disabled_client_tools(),
            vec!["CustomExec".to_string()]
        );
        let names2: Vec<String> = h
            .mcp_pool
            .get_session_tools("sess-cmc")
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_string))
            .collect();
        assert!(
            !names2
                .iter()
                .any(|name| name == "Read" || name == "Bash" || name == "CustomExec"),
            "turn 2 leaked local exec tools: {names2:?}"
        );

        let bound = wo_03_2_box_plane().with_client_mcp(true);
        h.engine
            .book
            .set_plane_binding("sess-cmc", None, std::slice::from_ref(&bound))
            .expect("bind session plane");
        h.engine
            .plane_bindings()
            .set_session_binding("sess-cmc", std::slice::from_ref(&bound))
            .expect("bind session ledger plane");
        let (status, body, resp_headers) = wo_03_2_send_chat_with_body(
            &h.engine,
            BTreeMap::new(),
            wo_03_2_tool_body(vec![
                msg1.clone(),
                json!({"role": "assistant", "content": "ok:sess-cmc"}),
                json!({"role": "user", "content": "turn two box"}),
                json!({"role": "assistant", "content": "ok:sess-cmc"}),
                json!({"role": "user", "content": "turn three box"}),
            ]),
            ClientAbort::new(),
            "rid-wo032-cmc-3",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&resp_headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("c_box")
        );
        let target3 = h
            .mcp_pool
            .session_target_plane("sess-cmc")
            .expect("turn 3 plane");
        assert!(target3.is_client_mcp());
        assert_eq!(
            target3.disabled_client_tools(),
            vec!["CustomExec".to_string()]
        );
        assert!(
            h.engine
                .book
                .plane_binding("sess-cmc")
                .and_then(|record| record.execution_planes.first().cloned())
                .is_some_and(|spec| spec.is_client_mcp())
        );

        let mut inline_headers = BTreeMap::new();
        inline_headers.insert(
            MOLTEN_PLANES_JSON_HEADER.to_string(),
            json!([{
                "id": "inline_box",
                "params": {
                    "_molten_client_mcp": true,
                    "workdir": "/srv/inline",
                    "_molten_disabled_client_tools": ["CustomExec"]
                }
            }])
            .to_string(),
        );
        let (status, body, resp_headers) = wo_03_2_send_chat_with_body(
            &h.engine,
            inline_headers,
            wo_03_2_tool_body(vec![json!({"role": "user", "content": "inline opening"})]),
            ClientAbort::new(),
            "rid-wo032-cmc-4",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&resp_headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("inline_box")
        );
        let inline_plane = h
            .mcp_pool
            .session_target_plane("sess-inline")
            .expect("inline plane");
        assert!(inline_plane.is_client_mcp());
        assert_eq!(
            inline_plane.params.get("workdir"),
            Some(&json!("/srv/inline"))
        );
        assert_eq!(
            inline_plane.disabled_client_tools(),
            vec!["CustomExec".to_string()]
        );
        let inline_names: Vec<String> = h
            .mcp_pool
            .get_session_tools("sess-inline")
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_string))
            .collect();
        assert!(
            !inline_names
                .iter()
                .any(|name| name == "Read" || name == "Bash" || name == "CustomExec"),
            "inline client_mcp plane leaked local exec tools: {inline_names:?}"
        );
        assert!(inline_names.iter().any(|name| name == "mcp_call"));

        h.engine
            .plane_bindings()
            .set_workspace_binding("/srv/client_mcp_ws", "c_box")
            .expect("workspace plane binding");
        let mut ws_headers = BTreeMap::new();
        ws_headers.insert(
            MOLTEN_WORKSPACE_HEADER.to_string(),
            "/srv/client_mcp_ws/project".to_string(),
        );
        ws_headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "1".to_string());
        let (status, body, resp_headers) = wo_03_2_send_chat_with_body(
            &h.engine,
            ws_headers,
            wo_03_2_tool_body(vec![
                json!({"role": "user", "content": "workspace opening"}),
            ]),
            ClientAbort::new(),
            "rid-wo032-cmc-5",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&resp_headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("c_box")
        );
        let ws_plane = h
            .mcp_pool
            .session_target_plane("sess-ws")
            .expect("workspace plane");
        assert!(ws_plane.is_client_mcp());
        assert_eq!(ws_plane.params.get("workdir"), Some(&json!("/srv/box")));
        assert_eq!(
            ws_plane.disabled_client_tools(),
            vec!["CustomExec".to_string()]
        );
        let ws_names: Vec<String> = h
            .mcp_pool
            .get_session_tools("sess-ws")
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str).map(str::to_string))
            .collect();
        assert!(
            !ws_names
                .iter()
                .any(|name| name == "Read" || name == "Bash" || name == "CustomExec"),
            "workspace client_mcp plane leaked local exec tools: {ws_names:?}"
        );
        assert!(ws_names.iter().any(|name| name == "mcp_call"));
    }

    #[tokio::test]
    async fn wo_03_2_orphan_suspended_turn_keeps_committed_branch_and_cold_replays() {
        let (driver, mut started_rx) = ScriptedDriver::new(&["sess-orphan"], 2, true);
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(MoltenConfig::default(), driver.clone());

        let msg1 = json!({"role": "user", "content": "turn one orphan history"});
        let (status, body, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({"model": "mock-model", "stream": false, "messages": [msg1.clone()]}),
            ClientAbort::new(),
            "rid-wo032-orphan-1",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(started_rx.recv().await, Some(1));
        let committed = engine.book.all();
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].session_id, "sess-orphan");
        assert_eq!(committed[0].reply, "reply-1");
        assert_eq!(committed[0].turn_items, Some(1));

        let ctx_dir = wo_03_2_seed_committed_session_state(&engine, "sess-orphan");

        let msg1_turn2 = msg1.clone();
        let turn2 = {
            let engine = engine.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    BTreeMap::new(),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            msg1_turn2,
                            json!({"role": "assistant", "content": "reply-1"}),
                            json!({"role": "user", "content": "turn two suspended"})
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-wo032-orphan-2",
                )
                .await
            })
        };
        assert_eq!(started_rx.recv().await, Some(2));
        let turn = {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(turn) = engine
                    .active_turns
                    .lock()
                    .unwrap()
                    .get("sess-orphan")
                    .cloned()
                {
                    break turn;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "active turn was not registered"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let (parked, _parked_rx) = ParkedMcpCall::new(
            Some("req-orphan-1".to_string()),
            "Bash".to_string(),
            json!({"command": "sleep 5"}),
        );
        turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&turn);
        let (suspend_status, _, _) = tokio::time::timeout(Duration::from_secs(5), turn2)
            .await
            .expect("suspended turn response")
            .expect("turn2 join");
        assert_eq!(suspend_status, StatusCode::OK);
        assert!(turn.inner.lock().unwrap().suspended.is_some());

        assert!(TurnPoolHooks::cancel_tool_call(
            &*engine,
            "sess-orphan",
            "req-orphan-1"
        ));
        wo_03_2_wait_until(
            || {
                driver
                    .cleaned_sessions
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s == "sess-orphan")
                    && !engine
                        .cleaning_sessions
                        .lock()
                        .unwrap()
                        .contains("sess-orphan")
            },
            "orphaned dirty session close and clean",
        )
        .await;

        let preserved = engine.book.all();
        assert_eq!(preserved.len(), 1, "preserved={preserved:?}");
        assert_eq!(preserved[0].session_id, "sess-orphan");
        assert_eq!(preserved[0].reply, "reply-1");
        assert_eq!(preserved[0].turn_items, Some(1));
        assert!(!engine.book.session_transcript("sess-orphan").is_empty());
        assert!(engine.book.plane_binding("sess-orphan").is_some());
        assert!(
            engine
                .plane_bindings()
                .session_binding("sess-orphan")
                .is_some()
        );
        assert_eq!(
            engine
                .context_store
                .read_kept_reply("sess-orphan")
                .as_deref(),
            Some("kept-turn-1")
        );
        assert!(ctx_dir.exists());
        assert!(!mcp_pool.is_session_live("sess-orphan"));
        assert!(
            !engine
                .session_backends
                .lock()
                .unwrap()
                .contains_key("sess-orphan")
        );

        let (status3, body3, headers3) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    msg1,
                    json!({"role": "assistant", "content": "reply-1"}),
                    json!({"role": "user", "content": "turn three orphan recovered"})
                ]
            }),
            ClientAbort::new(),
            "rid-wo032-orphan-3",
        )
        .await;
        assert_eq!(status3, StatusCode::OK, "body={body3}");
        assert_eq!(started_rx.recv().await, Some(3));
        let cold_sid = test_header(&headers3, MOLTEN_SESSION_HEADER).expect("cold session header");
        assert_ne!(cold_sid, "sess-orphan");
        assert_eq!(
            *driver.load_session_calls.lock().unwrap(),
            vec!["sess-orphan".to_string()]
        );
        assert_eq!(driver.new_session_count.load(Ordering::SeqCst), 2);
        let prompt_text = driver
            .prompt_texts
            .lock()
            .unwrap()
            .last()
            .cloned()
            .unwrap_or_default();
        assert!(
            prompt_text.contains("turn one orphan history"),
            "cold prompt missing first turn history: {prompt_text}"
        );
        assert!(
            prompt_text.contains("turn three orphan recovered"),
            "cold prompt missing new user message: {prompt_text}"
        );
        let branches = engine.book.all();
        assert_eq!(branches.len(), 1, "branches={branches:?}");
        assert_eq!(branches[0].session_id, cold_sid);
        assert_eq!(branches[0].reply, "reply-3");
        assert!(
            mcp_pool
                .session_target_plane(cold_sid)
                .is_some_and(|spec| spec.is_client_mcp())
        );
    }

    enum ScriptedPromptAction {
        Reply(String),
        Err(DriverError),
        WaitForCancel,
    }

    struct RecoveryScriptDriver {
        next_ids: Mutex<VecDeque<String>>,
        actions: Mutex<VecDeque<ScriptedPromptAction>>,
        prompts: Mutex<Vec<(String, String)>>,
        cleaned: Mutex<Vec<String>>,
        started_tx: mpsc::UnboundedSender<usize>,
        prompt_counter: AtomicU64,
        cancel_notify: Arc<Notify>,
    }

    impl RecoveryScriptDriver {
        fn new(
            session_ids: &[&str],
            actions: Vec<ScriptedPromptAction>,
        ) -> (Arc<Self>, mpsc::UnboundedReceiver<usize>) {
            let (tx, rx) = mpsc::unbounded_channel();
            (
                Arc::new(Self {
                    next_ids: Mutex::new(session_ids.iter().map(|s| (*s).to_string()).collect()),
                    actions: Mutex::new(actions.into()),
                    prompts: Mutex::new(Vec::new()),
                    cleaned: Mutex::new(Vec::new()),
                    started_tx: tx,
                    prompt_counter: AtomicU64::new(0),
                    cancel_notify: Arc::new(Notify::new()),
                }),
                rx,
            )
        }
    }

    impl ReasoningDriver for RecoveryScriptDriver {
        fn kind(&self) -> UpstreamKind {
            UpstreamKind::ClaudeCode
        }

        fn display_name(&self) -> &'static str {
            "claude-code"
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

        fn new_session<'life0, 'async_trait>(
            &'life0 self,
            _opts: SessionOpenOptions,
        ) -> Pin<Box<dyn Future<Output = Result<OpenedSession, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let sid = self
                    .next_ids
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| "sess-extra".to_string());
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
            blocks: Vec<molten_core::history::PromptBlock>,
            _timeout_ms: u64,
            _on_update: molten_drivers::UpdateCallback,
        ) -> Pin<Box<dyn Future<Output = Result<PromptOutcome, DriverError>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            let text = blocks
                .iter()
                .filter_map(|b| match b {
                    molten_core::history::PromptBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            let call_num = self.prompt_counter.fetch_add(1, Ordering::SeqCst) as usize + 1;
            let action = self
                .actions
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| ScriptedPromptAction::Reply(format!("ok-{call_num}")));
            let cancel_notify = self.cancel_notify.clone();
            Box::pin(async move {
                self.prompts.lock().unwrap().push((sid, text));
                let _ = self.started_tx.send(call_num);
                match action {
                    ScriptedPromptAction::Reply(resp) => Ok(PromptOutcome {
                        response: resp,
                        stop_reason: Some("end_turn".to_string()),
                        usage: None,
                        image_direct_supported: None,
                    }),
                    ScriptedPromptAction::Err(err) => Err(err),
                    ScriptedPromptAction::WaitForCancel => {
                        cancel_notify.notified().await;
                        Ok(PromptOutcome {
                            response: String::new(),
                            stop_reason: Some("cancelled".to_string()),
                            usage: None,
                            image_direct_supported: None,
                        })
                    }
                }
            })
        }

        fn cancel(&self, _session_id: &str) {
            self.cancel_notify.notify_waiters();
        }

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

        fn clean_saved_session<'life0, 'life1, 'async_trait>(
            &'life0 self,
            session_id: &'life1 str,
        ) -> Pin<Box<dyn Future<Output = bool> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            let sid = session_id.to_string();
            Box::pin(async move {
                self.cleaned.lock().unwrap().push(sid);
                true
            })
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

    #[tokio::test]
    async fn single_session_rpc_failure_silently_rebuilds_same_slot_without_cooldown() {
        let (driver, _rx) = RecoveryScriptDriver::new(
            &["sess-old", "sess-rebuilt"],
            vec![
                ScriptedPromptAction::Reply("reply-1".into()),
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "Error: Session ID 817159ba-401a-403b-8429-12345678502a is already in use."
                        .into(),
                )),
                ScriptedPromptAction::Reply("reply-2-recovered".into()),
            ],
        );
        let (_tmp, engine, _mcp_pool) =
            make_wo_03_2_engine(MoltenConfig::default(), driver.clone());

        let msg1 = json!({"role": "user", "content": "opening question"});
        let (status1, body1, headers1) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({"model": "mock-model", "stream": false, "messages": [msg1.clone()]}),
            ClientAbort::new(),
            "rid-rebuild-1",
        )
        .await;
        assert_eq!(status1, StatusCode::OK, "body={body1}");
        assert_eq!(
            test_header(&headers1, MOLTEN_SESSION_HEADER),
            Some("sess-old")
        );

        let (status2, body2, headers2) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    msg1,
                    json!({"role": "assistant", "content": "reply-1"}),
                    json!({"role": "user", "content": "follow-up after collision"})
                ]
            }),
            ClientAbort::new(),
            "rid-rebuild-2",
        )
        .await;
        assert_eq!(status2, StatusCode::OK, "body={body2}");
        assert_eq!(
            body2["choices"][0]["message"]["content"].as_str(),
            Some("reply-2-recovered")
        );
        assert_eq!(
            test_header(&headers2, MOLTEN_SESSION_HEADER),
            Some("sess-rebuilt")
        );
        assert!(engine.backends[0].is_cooling_down().is_none());
        let prompts = driver.prompts.lock().unwrap().clone();
        assert_eq!(prompts.len(), 3);
        assert_eq!(prompts[1].0, "sess-old");
        assert_eq!(prompts[2].0, "sess-rebuilt");
        assert!(prompts[2].1.contains("opening question"));
        assert!(prompts[2].1.contains("follow-up after collision"));
        let branches = engine.book.all();
        assert_eq!(branches.len(), 1);
        assert_eq!(branches[0].session_id, "sess-rebuilt");
        assert_eq!(branches[0].reply, "reply-2-recovered");
    }

    #[tokio::test]
    async fn repeated_single_session_failures_do_not_trip_slot_cooldown_but_slot_faults_do() {
        let (driver, _rx) = RecoveryScriptDriver::new(
            &[
                "s1", "s1r", "s2", "s2r", "s3", "s3r", "t1", "t2", "t3", "q1",
            ],
            vec![
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "claude process exited without output".into(),
                )),
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "claude process exited without output".into(),
                )),
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "Error: Session ID abc is already in use.".into(),
                )),
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "Error: Session ID def is already in use.".into(),
                )),
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "No conversation found with session ID: s3".into(),
                )),
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "No conversation found with session ID: s3r".into(),
                )),
                ScriptedPromptAction::Err(DriverError::Timeout("upstream timed out".into())),
                ScriptedPromptAction::Err(DriverError::Timeout("upstream timed out".into())),
                ScriptedPromptAction::Err(DriverError::Timeout("upstream timed out".into())),
            ],
        );
        let (_tmp, engine, _mcp_pool) =
            make_wo_03_2_engine(MoltenConfig::default(), driver.clone());

        for idx in 1..=3 {
            let (status, _, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": format!("single session crash {idx}")}]
                }),
                ClientAbort::new(),
                &format!("rid-noslot-{idx}"),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_GATEWAY);
            assert!(
                engine.backends[0].is_cooling_down().is_none(),
                "single-session failure #{idx} must not cool down backend slot"
            );
        }
        assert_eq!(driver.prompts.lock().unwrap().len(), 6);

        for idx in 1..=2 {
            let (status, _, _) = wo_03_2_send_chat_with_body(
                &engine,
                BTreeMap::new(),
                json!({
                    "model": "mock-model",
                    "stream": false,
                    "messages": [{"role": "user", "content": format!("timeout {idx}")}]
                }),
                ClientAbort::new(),
                &format!("rid-to-{idx}"),
            )
            .await;
            assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
            assert!(
                engine.backends[0].is_cooling_down().is_none(),
                "single-slot timeout #{idx} must not prematurely cool down before 3 strikes"
            );
        }

        let (status3, _, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "timeout 3"}]
            }),
            ClientAbort::new(),
            "rid-to-3",
        )
        .await;
        assert_eq!(status3, StatusCode::GATEWAY_TIMEOUT);
        assert!(
            engine.backends[0].is_cooling_down().is_some(),
            "3 consecutive slot timeouts must trip slot cooldown"
        );

        let (driver_q, _rx_q) = RecoveryScriptDriver::new(
            &["sq1"],
            vec![ScriptedPromptAction::Err(DriverError::Rpc(
                "You've reached your credit usage limit. Please upgrade your subscription plan to get more resources."
                    .into(),
            ))],
        );
        let (_tmp_q, engine_q, _mcp_pool_q) =
            make_wo_03_2_engine(MoltenConfig::default(), driver_q.clone());
        let (q_status, _, _) = wo_03_2_send_chat_with_body(
            &engine_q,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "quota check"}]
            }),
            ClientAbort::new(),
            "rid-quota-1",
        )
        .await;
        assert_eq!(q_status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(driver_q.prompts.lock().unwrap().len(), 1);
        assert_eq!(
            engine_q.backends[0].is_cooling_down().map(|(_, r)| r),
            Some("rate_limited".to_string())
        );
    }

    #[tokio::test]
    async fn tool_interrupt_resume_failure_rebuilds_from_latest_body_with_tool_result() {
        let (driver, mut started_rx) = RecoveryScriptDriver::new(
            &["sess-intr-old", "sess-intr-new"],
            vec![
                ScriptedPromptAction::WaitForCancel,
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "No conversation found with session ID: sess-intr-old".into(),
                )),
                ScriptedPromptAction::Reply("rebuilt-after-interrupt".into()),
            ],
        );
        let mut cfg = MoltenConfig::default();
        cfg.acp.interrupt_cancel_ms = 20;
        let (_tmp, engine, _mcp_pool) = make_wo_03_2_engine(cfg, driver.clone());

        let msg1 = json!({"role": "user", "content": "run initial tool"});
        let round0 = {
            let engine = engine.clone();
            let msg1 = msg1.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    BTreeMap::new(),
                    json!({"model": "mock-model", "stream": false, "messages": [msg1]}),
                    ClientAbort::new(),
                    "rid-intr-0",
                )
                .await
            })
        };
        assert_eq!(started_rx.recv().await, Some(1));

        let turn = {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(t) = engine
                    .active_turns
                    .lock()
                    .unwrap()
                    .get("sess-intr-old")
                    .cloned()
                {
                    break t;
                }
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let (parked, _parked_rx) = ParkedMcpCall::new(
            Some("req-intr-1".to_string()),
            "Read".to_string(),
            json!({"file_path": "/tmp/demo.txt"}),
        );
        let call_id = parked.openai_id.clone();
        turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&turn);

        let (susp_status, _, _) = tokio::time::timeout(Duration::from_secs(5), round0)
            .await
            .expect("suspend timeout")
            .expect("suspend join");
        assert_eq!(susp_status, StatusCode::OK);

        let (resume_status, resume_body, resume_headers) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    msg1,
                    {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{
                            "id": call_id,
                            "type": "function",
                            "function": {"name": "Read", "arguments": "{\"file_path\":\"/tmp/demo.txt\"}"}
                        }]
                    },
                    {
                        "role": "tool",
                        "tool_call_id": call_id,
                        "content": "TOOL_PAYLOAD_MARKER_42"
                    },
                    {
                        "role": "user",
                        "content": "QUEUED_USER_INSTRUCTION_99"
                    }
                ]
            }),
            ClientAbort::new(),
            "rid-intr-1",
        )
        .await;
        assert_eq!(resume_status, StatusCode::OK, "body={resume_body}");
        assert_eq!(
            resume_body["choices"][0]["message"]["content"].as_str(),
            Some("rebuilt-after-interrupt")
        );
        assert_eq!(
            test_header(&resume_headers, MOLTEN_SESSION_HEADER),
            Some("sess-intr-new")
        );
        assert!(engine.backends[0].is_cooling_down().is_none());
        let prompts = driver.prompts.lock().unwrap().clone();
        assert_eq!(prompts.len(), 3);
        assert_eq!(prompts[1].0, "sess-intr-old");
        assert_eq!(prompts[2].0, "sess-intr-new");
        assert!(
            prompts[2].1.contains("TOOL_PAYLOAD_MARKER_42"),
            "rebuilt prompt must include tool result from latest_body: {}",
            prompts[2].1
        );
        assert!(
            prompts[2].1.contains("QUEUED_USER_INSTRUCTION_99"),
            "rebuilt prompt must include queued user message from latest_body: {}",
            prompts[2].1
        );
    }

    fn spatiotemporal_03_4_models() -> Vec<ModelEntry> {
        vec![ModelEntry {
            id: "mock-model".to_string(),
            name: "Mock Model".to_string(),
        }]
    }

    fn spatiotemporal_03_4_session_headers(session_id: &str) -> BTreeMap<String, String> {
        let mut headers = BTreeMap::new();
        headers.insert(MOLTEN_SESSION_HEADER.to_string(), session_id.to_string());
        headers
    }

    fn spatiotemporal_03_4_make_engine(
        dir: &std::path::Path,
        mut cfg: MoltenConfig,
        driver: Arc<dyn ReasoningDriver>,
    ) -> (Arc<TurnEngine>, Arc<McpPoolManager>) {
        let dir_buf = dir.to_path_buf();
        cfg.acp.mcp_ready_wait_ms = Some(0);
        cfg.acp.mcp_ready_retries = 0;
        cfg.min_interval_ms = 0;
        cfg.jitter_ms = 0;
        let logger = Arc::new(RequestLogger::new(&dir_buf));
        let book = Arc::new(BranchBook::new(&dir_buf));
        let task_ledger = Arc::new(TaskLedger::new(&dir_buf));
        let context_store = Arc::new(ContextStore::new(&dir_buf, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &dir_buf));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir_buf.clone(),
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
        mcp_pool.set_execution_fabric(Arc::new(ExecutionFabricRegistry::new()));
        let slot = BackendSlot::from_named_driver(
            "acp",
            &cfg,
            &dir_buf,
            driver,
            true,
            Vec::new(),
            None,
            None,
        );
        slot.set_models(spatiotemporal_03_4_models());
        let engine = TurnEngine::new_with_slots(
            cfg,
            dir_buf.clone(),
            vec![slot],
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool.clone()),
            trace_recorder,
            logger,
        );
        engine.set_plane_bindings(Arc::new(SessionPlaneBindings::new(&dir_buf)));
        (engine, mcp_pool)
    }

    async fn spatiotemporal_03_4_wait_active_turn(
        engine: &Arc<TurnEngine>,
        session_id: &str,
    ) -> Arc<ActiveTurn> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(turn) = engine.active_turns.lock().unwrap().get(session_id).cloned() {
                return turn;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "active turn {session_id} was not registered"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn spatiotemporal_03_4_run_activation_case(
        session_id: &str,
        tail: &str,
        header_activate: bool,
    ) {
        let (driver, mut started_rx) = ScriptedDriver::new(&[session_id], 2, true);
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(MoltenConfig::default(), driver.clone());

        let msg1 = json!({"role": "user", "content": "turn one history"});
        let (status1, body1, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({"model": "mock-model", "stream": false, "messages": [msg1.clone()]}),
            ClientAbort::new(),
            &format!("rid-{session_id}-1"),
        )
        .await;
        assert_eq!(status1, StatusCode::OK, "body1={body1}");
        assert_eq!(started_rx.recv().await, Some(1));
        wo_03_2_seed_committed_session_state(&engine, session_id);

        let turn2 = {
            let engine = engine.clone();
            let msg1 = msg1.clone();
            let headers = spatiotemporal_03_4_session_headers(session_id);
            let rid = format!("rid-{session_id}-2");
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    headers,
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            msg1,
                            {"role": "assistant", "content": "reply-1"},
                            {"role": "user", "content": "turn two suspended"}
                        ]
                    }),
                    ClientAbort::new(),
                    &rid,
                )
                .await
            })
        };
        assert_eq!(started_rx.recv().await, Some(2));
        let turn = spatiotemporal_03_4_wait_active_turn(&engine, session_id).await;
        let (parked, parked_rx) = ParkedMcpCall::new(
            Some("req-activate-1".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "continue?"}),
        );
        turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&turn);
        let (suspend_status, _, _) = tokio::time::timeout(Duration::from_secs(5), turn2)
            .await
            .expect("suspended turn response")
            .expect("turn2 join");
        assert_eq!(suspend_status, StatusCode::OK);
        assert!(turn.inner.lock().unwrap().suspended.is_some());

        let (busy_status, busy_body, _) = wo_03_2_send_chat_with_body(
            &engine,
            spatiotemporal_03_4_session_headers(session_id),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    msg1.clone(),
                    {"role": "assistant", "content": "reply-1"},
                    {"role": "user", "content": "ordinary continuation"}
                ]
            }),
            ClientAbort::new(),
            &format!("rid-{session_id}-busy"),
        )
        .await;
        assert_eq!(busy_status, StatusCode::CONFLICT, "busy body={busy_body}");
        assert_eq!(busy_body["error"]["code"].as_str(), Some("session_busy"));

        let mut act_headers = spatiotemporal_03_4_session_headers(session_id);
        if header_activate {
            act_headers.insert(MOLTEN_ACTIVATE_HEADER.to_string(), "true".to_string());
        }
        let (act_status, act_body, act_resp_headers) = wo_03_2_send_chat_with_body(
            &engine,
            act_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    msg1.clone(),
                    {"role": "assistant", "content": "reply-1"},
                    {"role": "user", "content": tail}
                ]
            }),
            ClientAbort::new(),
            &format!("rid-{session_id}-activate"),
        )
        .await;
        assert_eq!(act_status, StatusCode::OK, "activation body={act_body}");
        assert_eq!(
            test_header(&act_resp_headers, MOLTEN_SESSION_HEADER),
            Some(session_id)
        );
        assert_eq!(
            act_body["choices"][0]["message"]["content"].as_str(),
            Some("reply-3")
        );
        let prompt_text = driver
            .prompt_texts
            .lock()
            .unwrap()
            .last()
            .cloned()
            .unwrap_or_default();
        assert!(
            prompt_text.contains("继续任务"),
            "prompt_text={prompt_text}"
        );
        assert!(
            !prompt_text.contains("/activate"),
            "prompt_text={prompt_text}"
        );
        assert!(
            !prompt_text.contains("<molten-activate"),
            "prompt_text={prompt_text}"
        );
        let parked_resp = tokio::time::timeout(Duration::from_secs(5), parked_rx)
            .await
            .expect("parked answer timeout")
            .expect("parked answer rx");
        assert!(parked_resp.is_error);
        let parked_text = parked_resp
            .content
            .first()
            .and_then(|c| c.get("text"))
            .and_then(Value::as_str)
            .unwrap_or("");
        assert!(
            parked_text.contains("session activated by another control client"),
            "parked_text={parked_text}"
        );
        assert!(!engine.active_turns.lock().unwrap().contains_key(session_id));
        assert!(!engine.busy_sessions.lock().unwrap().contains(session_id));
        assert!(!engine.busy_owners.lock().unwrap().contains_key(session_id));
        assert!(
            !engine
                .opening_gates
                .lock()
                .unwrap()
                .contains_key(&format!("attach:{session_id}"))
        );
        assert!(
            engine
                .turns_by_scope
                .lock()
                .unwrap()
                .values()
                .all(|t| !Arc::ptr_eq(t, &turn))
        );
        let binding = engine
            .book
            .plane_binding(session_id)
            .expect("plane binding preserved");
        assert!(
            binding
                .execution_planes
                .first()
                .is_some_and(|p| p.is_client_mcp())
        );
        assert!(engine.book.session_transcript(session_id).iter().any(|m| {
            m.get("content")
                .and_then(Value::as_str)
                .is_some_and(|c| c.contains("turn one history"))
        }));
        assert!(
            mcp_pool.is_session_live(session_id),
            "activated hot session must stay live"
        );
    }

    #[tokio::test]
    async fn spatiotemporal_03_4_inline_activate_preempts_suspended_turn() {
        spatiotemporal_03_4_run_activation_case("sess-act-inline", "/activate 继续任务", false)
            .await;
        spatiotemporal_03_4_run_activation_case(
            "sess-act-tag",
            "继续任务 <molten-activate/>",
            false,
        )
        .await;
        spatiotemporal_03_4_run_activation_case("sess-act-header", "继续任务", true).await;
    }

    #[tokio::test]
    async fn spatiotemporal_03_4_model_plane_selector_routes_and_persists() {
        let tmp = TempDir::new().expect("tempdir");
        let mut cfg = MoltenConfig {
            execution_planes: vec![plane_spec("gpu_edge"), plane_spec("local_cpu")],
            ..Default::default()
        };
        cfg.features.multi_plane = true;
        let driver = MockDriver::with_session_ids(&["sess-model-plane"]);
        let (engine, mcp_pool) = spatiotemporal_03_4_make_engine(tmp.path(), cfg, driver.clone());
        assert_eq!(
            engine.known_execution_plane_ids(),
            vec!["gpu_edge".to_string(), "local_cpu".to_string()]
        );

        let (status, body, headers) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model@gpu_edge",
                "stream": false,
                "messages": [{"role": "user", "content": "run on edge"}]
            }),
            ClientAbort::new(),
            "rid-model-plane-1",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&headers, MOLTEN_SESSION_HEADER),
            Some("sess-model-plane")
        );
        assert_eq!(
            test_header(&headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("gpu_edge")
        );
        assert_eq!(
            mcp_pool
                .session_target_plane("sess-model-plane")
                .map(|p| p.id),
            Some("gpu_edge".to_string())
        );
        let binding = engine
            .book
            .plane_binding("sess-model-plane")
            .expect("model plane binding persisted");
        assert_eq!(
            binding.execution_planes.first().map(|p| p.id.as_str()),
            Some("gpu_edge")
        );

        let (bad_status, bad_body, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model@ghost_plane",
                "stream": false,
                "messages": [{"role": "user", "content": "bad plane"}]
            }),
            ClientAbort::new(),
            "rid-model-plane-bad",
        )
        .await;
        assert_eq!(bad_status, StatusCode::BAD_REQUEST, "body={bad_body}");

        let tmp_off = TempDir::new().expect("tempdir off");
        let mut off_cfg = MoltenConfig {
            execution_planes: vec![plane_spec("gpu_edge")],
            ..Default::default()
        };
        off_cfg.features.multi_plane = false;
        let off_driver = MockDriver::with_session_ids(&[]);
        let (off_engine, _off_pool) =
            spatiotemporal_03_4_make_engine(tmp_off.path(), off_cfg, off_driver);
        assert!(off_engine.known_execution_plane_ids().is_empty());
    }

    #[tokio::test]
    async fn spatiotemporal_03_4_separated_plane_persists_across_cold_restart() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path();
        let cfg = MoltenConfig {
            execution_planes: vec![plane_spec("c_sep")],
            ..Default::default()
        };
        let driver1 = MockDriver::with_session_ids(&["sess-cold-sep"]);
        let (engine1, mcp1) = spatiotemporal_03_4_make_engine(dir, cfg.clone(), driver1.clone());
        let mut headers = BTreeMap::new();
        headers.insert(MOLTEN_PLANES_HEADER.to_string(), "c_sep".to_string());
        headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "true".to_string());
        let (status1, body1, resp_headers1) = wo_03_2_send_chat_with_body(
            &engine1,
            headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "turn one separated"}]
            }),
            ClientAbort::new(),
            "rid-sep-1",
        )
        .await;
        assert_eq!(status1, StatusCode::OK, "body={body1}");
        assert_eq!(
            test_header(&resp_headers1, MOLTEN_SESSION_HEADER),
            Some("sess-cold-sep")
        );
        assert_eq!(
            test_header(&resp_headers1, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("c_sep")
        );
        let binding = engine1
            .book
            .plane_binding("sess-cold-sep")
            .expect("persisted separated binding");
        assert_eq!(
            binding.execution_planes.first().map(|p| p.id.as_str()),
            Some("c_sep")
        );
        assert!(
            binding
                .execution_planes
                .first()
                .is_some_and(|p| p.is_client_mcp())
        );
        assert!(
            mcp1.session_target_plane("sess-cold-sep")
                .is_some_and(|p| p.is_client_mcp())
        );
        drop(engine1);
        drop(mcp1);

        let driver2 = MockDriver::with_session_ids(&[]);
        let (engine2, mcp2) = spatiotemporal_03_4_make_engine(dir, cfg, driver2.clone());
        let mut cold_headers = BTreeMap::new();
        cold_headers.insert(MOLTEN_SESSION_HEADER.to_string(), "latest".to_string());
        let (status2, body2, resp_headers2) = wo_03_2_send_chat_with_body(
            &engine2,
            cold_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "cold takeover"}]
            }),
            ClientAbort::new(),
            "rid-sep-2",
        )
        .await;
        assert_eq!(status2, StatusCode::OK, "body={body2}");
        assert_eq!(
            test_header(&resp_headers2, MOLTEN_SESSION_HEADER),
            Some("sess-cold-sep")
        );
        assert_eq!(
            test_header(&resp_headers2, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("c_sep")
        );
        let cold_plane = mcp2
            .session_target_plane("sess-cold-sep")
            .expect("cold session target plane");
        assert_eq!(cold_plane.id, "c_sep");
        assert!(cold_plane.is_client_mcp());
        assert_eq!(driver2.load_session_count(), 1);
        assert_eq!(driver2.prompt_sessions(), vec!["sess-cold-sep".to_string()]);
    }

    #[tokio::test]
    async fn spatiotemporal_03_4_vault_migrates_on_switched_session_rebuild() {
        let (driver, _rx) = RecoveryScriptDriver::new(
            &["sess-vault-old", "sess-vault-new"],
            vec![
                ScriptedPromptAction::Reply("reply-1".into()),
                ScriptedPromptAction::Err(DriverError::Rpc(
                    "Error: Session ID 817159ba-401a-403b-8429-12345678502a is already in use."
                        .into(),
                )),
                ScriptedPromptAction::Reply("reply-2-recovered".into()),
            ],
        );
        let (_tmp, engine, _mcp_pool) =
            make_wo_03_2_engine(MoltenConfig::default(), driver.clone());
        let vault = Arc::new(SessionVaultStore::new());
        engine.set_vault_store(vault.clone());
        let secret = "sk-vault-switch-0123456789abcdef";
        let handle = vault.scrub_inbound_text("sess-vault-old", "read_file", secret);
        assert_ne!(handle, secret);

        let msg1 = json!({"role": "user", "content": "opening vault question"});
        let (status1, body1, headers1) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({"model": "mock-model", "stream": false, "messages": [msg1.clone()]}),
            ClientAbort::new(),
            "rid-vault-switch-1",
        )
        .await;
        assert_eq!(status1, StatusCode::OK, "body={body1}");
        assert_eq!(
            test_header(&headers1, MOLTEN_SESSION_HEADER),
            Some("sess-vault-old")
        );

        let (status2, body2, headers2) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    msg1,
                    {"role": "assistant", "content": "reply-1"},
                    {"role": "user", "content": "follow-up after collision"}
                ]
            }),
            ClientAbort::new(),
            "rid-vault-switch-2",
        )
        .await;
        assert_eq!(status2, StatusCode::OK, "body={body2}");
        assert_eq!(
            test_header(&headers2, MOLTEN_SESSION_HEADER),
            Some("sess-vault-new")
        );
        let mut payload = json!({"content": handle});
        assert_eq!(
            vault.rehydrate_outbound_json("sess-vault-new", &mut payload),
            1
        );
        assert_eq!(payload["content"], json!(secret));
    }

    #[tokio::test]
    async fn spatiotemporal_03_4_vault_migrates_on_cold_resume_rebuild() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path();
        let (driver1, _rx1) = ScriptedDriver::new(&["sess-vault-old"], 0, false);
        let (engine1, mcp1) =
            spatiotemporal_03_4_make_engine(dir, MoltenConfig::default(), driver1.clone());
        let msg1 = json!({"role": "user", "content": "opening cold vault question"});
        let (status1, body1, headers1) = wo_03_2_send_chat_with_body(
            &engine1,
            BTreeMap::new(),
            json!({"model": "mock-model", "stream": false, "messages": [msg1.clone()]}),
            ClientAbort::new(),
            "rid-vault-cold-1",
        )
        .await;
        assert_eq!(status1, StatusCode::OK, "body={body1}");
        assert_eq!(
            test_header(&headers1, MOLTEN_SESSION_HEADER),
            Some("sess-vault-old")
        );
        drop(engine1);
        drop(mcp1);

        let vault = Arc::new(SessionVaultStore::new());
        let secret = "sk-vault-cold-0123456789abcdef";
        let handle = vault.scrub_inbound_text("sess-vault-old", "read_file", secret);
        assert_ne!(handle, secret);
        let (driver2, _rx2) = ScriptedDriver::new(&["sess-vault-rebuilt"], 0, true);
        let (engine2, _mcp2) =
            spatiotemporal_03_4_make_engine(dir, MoltenConfig::default(), driver2.clone());
        engine2.set_vault_store(vault.clone());

        let (status2, body2, headers2) = wo_03_2_send_chat_with_body(
            &engine2,
            BTreeMap::new(),
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    msg1,
                    {"role": "assistant", "content": "reply-1"},
                    {"role": "user", "content": "follow-up after cold restart"}
                ]
            }),
            ClientAbort::new(),
            "rid-vault-cold-2",
        )
        .await;
        assert_eq!(status2, StatusCode::OK, "body={body2}");
        assert_eq!(
            test_header(&headers2, MOLTEN_SESSION_HEADER),
            Some("sess-vault-rebuilt")
        );
        assert_eq!(driver2.load_session_calls.lock().unwrap().len(), 1);
        let mut payload = json!({"content": handle});
        assert_eq!(
            vault.rehydrate_outbound_json("sess-vault-rebuilt", &mut payload),
            1
        );
        assert_eq!(payload["content"], json!(secret));
    }

    #[tokio::test]
    async fn spatiotemporal_03_4_activate_session_latest_resolves_active_only_session() {
        let (driver, mut started_rx) = ScriptedDriver::new(&["sess-active-only"], 1, true);
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(MoltenConfig::default(), driver.clone());
        let msg = json!({"role": "user", "content": "first turn suspended"});
        let run = {
            let engine = engine.clone();
            let msg = msg.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    BTreeMap::new(),
                    json!({"model": "mock-model", "stream": false, "messages": [msg]}),
                    ClientAbort::new(),
                    "rid-active-only-1",
                )
                .await
            })
        };
        assert_eq!(started_rx.recv().await, Some(1));
        let turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-active-only").await;
        let (parked, parked_rx) = ParkedMcpCall::new(
            Some("req-active-only".to_string()),
            "AskUserQuestion".to_string(),
            json!({"question": "blocked?"}),
        );
        turn.inner.lock().unwrap().pending.push(parked);
        engine.suspend_turn(&turn);
        let (status, _, _) = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("suspended response")
            .expect("run join");
        assert_eq!(status, StatusCode::OK);
        assert!(engine.book.all().is_empty());

        let outcome = engine.activate_session("latest").expect("activate latest");
        assert_eq!(outcome.session_id, "sess-active-only");
        assert!(outcome.activated);
        assert!(!outcome.preempted_in_flight);
        assert_eq!(outcome.cleared_pending_suspend, 1);
        let parked_resp = tokio::time::timeout(Duration::from_secs(5), parked_rx)
            .await
            .expect("parked answer")
            .expect("parked rx");
        assert!(parked_resp.is_error);
        assert!(
            !engine
                .active_turns
                .lock()
                .unwrap()
                .contains_key("sess-active-only")
        );
        assert!(
            !engine
                .busy_sessions
                .lock()
                .unwrap()
                .contains("sess-active-only")
        );
        assert!(mcp_pool.is_session_live("sess-active-only"));
        assert!(driver.cleaned_sessions.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn spatiotemporal_03_4_activate_session_in_flight_via_inspector() {
        let (driver, mut started_rx) = ScriptedDriver::new(&["sess-inflight"], 1, true);
        let (_tmp, engine, mcp_pool) = make_wo_03_2_engine(MoltenConfig::default(), driver.clone());
        let msg = json!({"role": "user", "content": "long running"});
        let run = {
            let engine = engine.clone();
            let msg = msg.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    BTreeMap::new(),
                    json!({"model": "mock-model", "stream": false, "messages": [msg]}),
                    ClientAbort::new(),
                    "rid-inflight-1",
                )
                .await
            })
        };
        assert_eq!(started_rx.recv().await, Some(1));
        let _turn = spatiotemporal_03_4_wait_active_turn(&engine, "sess-inflight").await;
        let outcome =
            <TurnEngine as SessionRuntimeInspector>::activate_session(&engine, "sess-inflight")
                .expect("activate in-flight");
        assert_eq!(outcome.session_id, "sess-inflight");
        assert!(outcome.activated);
        assert!(outcome.preempted_in_flight);
        assert_eq!(outcome.cleared_pending_suspend, 0);
        let _ = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("run timeout")
            .expect("run join");
        assert!(
            !engine
                .active_turns
                .lock()
                .unwrap()
                .contains_key("sess-inflight")
        );
        assert!(
            !engine
                .busy_sessions
                .lock()
                .unwrap()
                .contains("sess-inflight")
        );
        assert!(mcp_pool.is_session_live("sess-inflight"));
        assert!(driver.cleaned_sessions.lock().unwrap().is_empty());
        let missing = engine.activate_session("missing-session").unwrap_err();
        assert!(missing.contains("not found"), "missing={missing}");
        let inspector: &dyn SessionRuntimeInspector = &*engine;
        assert!(inspector.activate_session("missing-session").is_err());
    }

    #[tokio::test]
    async fn wo_02_2_empty_branch_book_latest_auto_creates_session() {
        // 1. Empty BranchBook + latest + separated execution plane c_alpha auto-creates and binds session
        let tmp = TempDir::new().expect("tempdir");
        let cfg = MoltenConfig {
            execution_planes: vec![plane_spec("c_alpha")],
            ..Default::default()
        };
        let driver = MockDriver::with_session_ids(&["sess-empty-plane-1"]);
        let (engine, _mcp) = spatiotemporal_03_4_make_engine(tmp.path(), cfg, driver);
        assert!(engine.book.all().is_empty());

        let mut missing_headers = BTreeMap::new();
        missing_headers.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "missing-sid-404".to_string(),
        );
        let (miss_status, miss_body, _) = wo_03_2_send_chat_with_body(
            &engine,
            missing_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "should 404"}]
            }),
            ClientAbort::new(),
            "rid-wo022-miss-empty",
        )
        .await;
        assert_eq!(miss_status, StatusCode::NOT_FOUND, "body={miss_body}");
        assert!(
            miss_body["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("unknown session id: missing-sid-404")),
            "body={miss_body}"
        );

        let mut plane_latest_headers = BTreeMap::new();
        plane_latest_headers.insert(MOLTEN_SESSION_HEADER.to_string(), "latest".to_string());
        plane_latest_headers.insert(MOLTEN_PLANES_HEADER.to_string(), "c_alpha".to_string());
        plane_latest_headers.insert(MOLTEN_CLIENT_MCP_HEADER.to_string(), "true".to_string());
        let (status, body, resp_headers) = wo_03_2_send_chat_with_body(
            &engine,
            plane_latest_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "first turn via plane latest"}]
            }),
            ClientAbort::new(),
            "rid-wo022-plane-latest",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body={body}");
        assert_eq!(
            test_header(&resp_headers, MOLTEN_SESSION_HEADER),
            Some("sess-empty-plane-1")
        );
        assert_eq!(
            test_header(&resp_headers, MOLTEN_EXECUTION_PLANE_HEADER),
            Some("c_alpha")
        );
        let all = engine.book.all();
        assert_eq!(all.len(), 1, "expected persisted session, got {all:?}");
        assert_eq!(all[0].session_id, "sess-empty-plane-1");
        let bound = engine
            .book
            .plane_binding("sess-empty-plane-1")
            .expect("persisted plane binding");
        assert_eq!(
            bound.execution_planes.first().map(|p| p.id.as_str()),
            Some("c_alpha")
        );
        let cached_bound = engine
            .plane_bindings()
            .session_binding("sess-empty-plane-1")
            .expect("cached plane binding");
        assert_eq!(cached_bound.first().map(|p| p.id.as_str()), Some("c_alpha"));

        // Non-empty BranchBook still rejects unknown explicit ID with 404
        let mut missing_after_headers = BTreeMap::new();
        missing_after_headers.insert(
            MOLTEN_SESSION_HEADER.to_string(),
            "missing-sid-404".to_string(),
        );
        let (miss_after_status, miss_after_body, _) = wo_03_2_send_chat_with_body(
            &engine,
            missing_after_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "still 404"}]
            }),
            ClientAbort::new(),
            "rid-wo022-miss-nonempty",
        )
        .await;
        assert_eq!(
            miss_after_status,
            StatusCode::NOT_FOUND,
            "body={miss_after_body}"
        );
        assert!(
            miss_after_body["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("unknown session id: missing-sid-404")),
            "body={miss_after_body}"
        );

        // 2. Empty BranchBook + plain /s/latest/v1 (case-insensitive) auto-creates session
        let tmp_plain = TempDir::new().expect("tempdir plain");
        let driver_plain = MockDriver::with_session_ids(&["sess-empty-plain-1"]);
        let (engine_plain, _mcp_plain) = spatiotemporal_03_4_make_engine(
            tmp_plain.path(),
            MoltenConfig::default(),
            driver_plain,
        );
        assert!(engine_plain.book.all().is_empty());
        let mut plain_latest_headers = BTreeMap::new();
        plain_latest_headers.insert(MOLTEN_SESSION_HEADER.to_string(), "LATEST".to_string());
        let (plain_status, plain_body, plain_resp_headers) = wo_03_2_send_chat_with_body(
            &engine_plain,
            plain_latest_headers,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [{"role": "user", "content": "first turn via plain latest"}]
            }),
            ClientAbort::new(),
            "rid-wo022-plain-latest",
        )
        .await;
        assert_eq!(plain_status, StatusCode::OK, "body={plain_body}");
        assert_eq!(
            test_header(&plain_resp_headers, MOLTEN_SESSION_HEADER),
            Some("sess-empty-plain-1")
        );
        assert_eq!(engine_plain.book.all().len(), 1);
    }

    #[tokio::test]
    async fn wo_02_2_preempted_in_flight_turn_returns_409_session_preempted() {
        let session_id = "sess-wo022-preempt";
        let (driver, mut started_rx) = ScriptedDriver::new(&[session_id], 2, true);
        let (_tmp, engine, _mcp_pool) = make_wo_03_2_engine(MoltenConfig::default(), driver);

        let msg1 = json!({"role": "user", "content": "turn one seed"});
        let (seed_status, seed_body, _) = wo_03_2_send_chat_with_body(
            &engine,
            BTreeMap::new(),
            json!({"model": "mock-model", "stream": false, "messages": [msg1.clone()]}),
            ClientAbort::new(),
            "rid-wo022-seed",
        )
        .await;
        assert_eq!(seed_status, StatusCode::OK, "seed_body={seed_body}");
        assert_eq!(started_rx.recv().await, Some(1));
        wo_03_2_seed_committed_session_state(&engine, session_id);

        // Start blocking in-flight turn A
        let run_a = {
            let engine = engine.clone();
            let msg1 = msg1.clone();
            tokio::spawn(async move {
                wo_03_2_send_chat_with_body(
                    &engine,
                    spatiotemporal_03_4_session_headers(session_id),
                    json!({
                        "model": "mock-model",
                        "stream": false,
                        "messages": [
                            msg1,
                            {"role": "assistant", "content": "reply-1"},
                            {"role": "user", "content": "in-flight A"}
                        ]
                    }),
                    ClientAbort::new(),
                    "rid-wo022-a",
                )
                .await
            })
        };
        assert_eq!(started_rx.recv().await, Some(2));
        let _active_a = spatiotemporal_03_4_wait_active_turn(&engine, session_id).await;
        assert!(
            engine
                .live_sessions()
                .iter()
                .any(|s| s.session_id == session_id && s.in_flight),
            "expected in_flight == true before preemption"
        );

        // Preempt via x-molten-activate turn B
        let mut headers_b = spatiotemporal_03_4_session_headers(session_id);
        headers_b.insert(MOLTEN_ACTIVATE_HEADER.to_string(), "true".to_string());
        let (status_b, body_b, _) = wo_03_2_send_chat_with_body(
            &engine,
            headers_b,
            json!({
                "model": "mock-model",
                "stream": false,
                "messages": [
                    msg1,
                    {"role": "assistant", "content": "reply-1"},
                    {"role": "user", "content": "takeover B"}
                ]
            }),
            ClientAbort::new(),
            "rid-wo022-b",
        )
        .await;
        assert_eq!(status_b, StatusCode::OK, "body_b={body_b}");
        assert_eq!(
            body_b["choices"][0]["message"]["content"].as_str(),
            Some("reply-3")
        );

        let (status_a, body_a, _) = tokio::time::timeout(Duration::from_secs(5), run_a)
            .await
            .expect("turn A completion timeout")
            .expect("turn A join");
        assert_eq!(status_a, StatusCode::CONFLICT, "body_a={body_a}");
        assert_eq!(
            body_a["error"]["code"].as_str(),
            Some("session_preempted"),
            "body_a={body_a}"
        );
        assert!(
            !body_a.to_string().contains("turn dropped"),
            "body_a={body_a}"
        );

        assert!(!engine.active_turns.lock().unwrap().contains_key(session_id));
        assert!(!engine.busy_sessions.lock().unwrap().contains(session_id));
        assert!(!engine.busy_owners.lock().unwrap().contains_key(session_id));
        assert!(
            !engine
                .opening_gates
                .lock()
                .unwrap()
                .contains_key(&format!("attach:{session_id}"))
        );
        assert!(
            !engine
                .live_sessions()
                .iter()
                .any(|s| s.session_id == session_id && s.in_flight),
            "expected in_flight == false after preemption completes"
        );

        // Streamed TurnSink before headers sent -> 409 JSON session_preempted
        let (head_sink, head_rx) = TurnSink::new(
            DownstreamProtocol::OpenAiChat,
            true,
            "rid-preempt-prehead".to_string(),
            1,
            "mock-model".to_string(),
        );
        head_sink.lock().unwrap().send_preempted_conflict();
        match head_rx.await.expect("prehead outcome") {
            HttpOutcome::Json { status, body, .. } => {
                assert_eq!(status, StatusCode::CONFLICT);
                assert_eq!(body["error"]["code"].as_str(), Some("session_preempted"));
            }
            HttpOutcome::Sse { .. } => panic!("expected 409 JSON before SSE headers sent"),
        }

        // Streamed TurnSink after SSE started -> protocol error frame containing session_preempted then close
        for protocol in [
            DownstreamProtocol::OpenAiChat,
            DownstreamProtocol::AnthropicMessages,
            DownstreamProtocol::OpenAiResponses,
        ] {
            let (sse_sink, sse_head_rx) = TurnSink::new(
                protocol,
                true,
                "rid-preempt-sse".to_string(),
                1,
                "mock-model".to_string(),
            );
            sse_sink.lock().unwrap().send_text("partial");
            let HttpOutcome::Sse { mut rx } = sse_head_rx.await.expect("sse outcome") else {
                panic!("expected SSE stream for {protocol:?}");
            };
            sse_sink.lock().unwrap().send_preempted_conflict();
            let mut combined = String::new();
            while let Some(chunk) = rx.recv().await {
                combined.push_str(&chunk);
            }
            assert!(
                combined.contains("session_preempted"),
                "protocol={protocol:?} combined={combined}"
            );
        }
    }

    #[test]
    fn quota_windows_projects_agy_and_codex_shapes() {
        let agy = json!({
            "command": {
                "data": {
                    "groups": [
                        {
                            "name": "Gemini models",
                            "buckets": [
                                { "window": "5h", "remaining_fraction": 0.75, "reset_time": "2026-12-26T10:00:00Z" },
                                { "window": "weekly", "remaining_fraction": 0.5 }
                            ]
                        },
                        {
                            "name": "Claude models",
                            "buckets": [
                                { "window": "5h", "remaining_fraction": 1.0 },
                                { "window": "weekly", "remaining_fraction": 0.9, "reset_time": "2026-12-30T00:00:00Z" }
                            ]
                        }
                    ]
                }
            }
        });
        let agy_win = quota_windows(&agy);
        let obj = agy_win.as_object().unwrap();
        assert_eq!(obj.len(), 4);
        assert_eq!(obj["gemini5h"]["used"], json!(0.25));
        assert_eq!(obj["gemini5h"]["reset"], json!("2026-12-26T10:00:00Z"));
        assert_eq!(obj["geminiWeekly"]["used"], json!(0.5));
        assert!(obj["geminiWeekly"].get("reset").is_none());
        assert_eq!(obj["claude5h"]["used"], json!(0.0));
        assert_eq!(obj["claudeWeekly"]["used"], json!(0.1));

        let codex = json!({
            "rateLimits": {
                "limitId": "codex",
                "primary": { "usedPercent": 6, "windowDurationMins": 300, "resetsAt": 1798303736_u64 },
                "secondary": { "usedPercent": 1, "windowDurationMins": 10080, "resetsAt": 1798890536_u64 },
                "planType": "plus"
            },
            "rateLimitsByLimitId": {
                "codex": {
                    "limitId": "codex",
                    "primary": { "usedPercent": 6, "windowDurationMins": 300, "resetsAt": 1798303736_u64 },
                    "secondary": { "usedPercent": 1, "windowDurationMins": 10080, "resetsAt": 1798890536_u64 }
                },
                "codex-spark": {
                    "limitId": "codex-spark",
                    "primary": { "usedPercent": 120, "windowDurationMins": 60 },
                    "secondary": { "windowDurationMins": 10080 }
                }
            }
        });
        let codex_win = quota_windows(&codex);
        let obj = codex_win.as_object().unwrap();
        assert_eq!(obj.len(), 3);
        assert_eq!(obj["codex5h"]["used"], json!(0.06));
        assert_eq!(obj["codex5h"]["reset"], json!(1798303736_u64));
        assert_eq!(obj["codexWeekly"]["used"], json!(0.01));
        assert_eq!(obj["codexWeekly"]["reset"], json!(1798890536_u64));
        assert_eq!(obj["codexspark1h"]["used"], json!(1.0));
        assert!(obj["codexspark1h"].get("reset").is_none());

        let single_fallback = quota_windows(&json!({
            "rateLimits": {
                "limitId": "codex",
                "primary": { "usedPercent": 0, "windowDurationMins": 1440 },
                "secondary": { "usedPercent": -5, "windowDurationMins": null }
            }
        }));
        let obj = single_fallback.as_object().unwrap();
        assert_eq!(obj.len(), 2);
        assert_eq!(obj["codexDaily"]["used"], json!(0.0));
        assert_eq!(obj["codexSecondary"]["used"], json!(0.0));

        let empty = quota_windows(&json!({ "rateLimitsByLimitId": {} }));
        assert_eq!(empty.as_object().unwrap().len(), 0);
    }
}
